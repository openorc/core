"""The authoritative typed runtime configuration schema of the Cline adapter
(issue #433).

A workflow role binding's ``runtime_config`` is adapter-specific construction
configuration, not a universal provider/model concept: the shared workflow,
domain, persistence, and API layers carry it as an opaque canonical mapping
and never interpret its fields. This module is the ONE authoritative typed
schema for the sole v1 adapter — the nested ``{"cline": {"provider": ...,
"model": ...}}`` shape — and every layer that needs to validate, persist, or
interpret the configuration reuses the models defined here instead of
reimplementing their field rules.

- ``RoleRuntimeConfiguration`` is the whole ``runtime_config`` mapping shape:
  an object keyed by concrete adapter (v1: exactly the ``cline`` key). The
  top-level object rejects unknown keys, so an unconfigured binding is
  represented by the whole value being ``None``/SQL NULL, never by an empty
  object or a null adapter entry.
- ``ClineRuntimeConfiguration`` is the concrete Cline configuration: the
  Owner-supplied opaque ``provider`` and ``model`` identifiers plus the
  optional ``reasoning_effort`` preference (issue #435). The identifiers are
  nonblank strings preserved verbatim — no vocabulary, no enum, no catalog,
  no normalization — and a complete pair is the only representable
  construction requirement (there are no independent field defaults). The
  optional ``reasoning_effort`` is the reusable runtime-neutral preference
  vocabulary (``none``, ``minimal``, ``low``, ``medium``, ``high``,
  ``xhigh``, ``max``); absent and null are equivalent and canonicalize to
  omission, so pair-only configurations and historical snapshots remain
  valid and same-value writes remain no-ops. Saving a selection never
  requires live runtime access, native inventory membership, or inference
  readiness: the concrete Cline integration maps the typed value to the
  qualified native construction inputs at construction time and fails
  closed there on an unconfigured binding.

Extensibility contract (issue #433): adding or changing a concrete adapter
configuration field ordinarily requires only changes to this module's schema,
the relevant consumers, and focused tests — never new database columns or
field-specific SQL constraints, shared workflow/service signatures, generic
persistence logic, or unrelated workflow tests.

No raw credentials or secret-bearing settings belong in runtime configuration.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, ValidationError, model_serializer

__all__ = [
    "REASONING_EFFORT_LEVELS",
    "ClineRuntimeConfiguration",
    "ReasoningEffortPreference",
    "RoleRuntimeConfiguration",
    "cline_provider_model_pair",
    "parse_cline_runtime_config",
    "validate_role_runtime_config",
]


#: The runtime-neutral reasoning-effort preference vocabulary (issue #435).
#: Defined once beside the authoritative schema it extends — a reusable
#: preference vocabulary, never a required universal adapter field. Absent
#: and null mean no explicit override; ``none`` is the explicit off
#: preference, distinct from both.
REASONING_EFFORT_LEVELS = ("none", "minimal", "low", "medium", "high", "xhigh", "max")

ReasoningEffortPreference = Literal["none", "minimal", "low", "medium", "high", "xhigh", "max"]


def _require_nonblank_opaque(value: str) -> str:
    """Reject a blank identifier without ever normalizing its content."""
    if not value.strip():
        raise ValueError("provider and model identifiers must be nonblank opaque strings")
    return value


OpaqueIdentifier = Annotated[str, AfterValidator(_require_nonblank_opaque)]


class ClineRuntimeConfiguration(BaseModel):
    """The concrete Cline adapter's role runtime configuration.

    Strict and closed: unknown fields are rejected, both identifiers are
    nonblank opaque strings preserved verbatim, and the optional
    ``reasoning_effort`` accepts only the neutral preference vocabulary.
    A complete provider/model pair is the only representable construction
    requirement; the effort preference is always optional and absent/null
    canonicalize to omission. The model's wrap serializer IS the canonical
    form: an unset effort is omitted from every serialized mapping
    (persistence, wire, and snapshots) while the typed OpenAPI schema keeps
    the full vocabulary exposed.
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    provider: OpaqueIdentifier
    model: OpaqueIdentifier
    reasoning_effort: ReasoningEffortPreference | None = None

    @model_serializer(mode="wrap")
    def _canonical_form(self, handler):
        # Canonical form (issue #435): an unset (absent or null) reasoning
        # effort serializes to omission, so pair-only mappings, historical
        # snapshots, and same-value writes stay byte-identical. The wrap
        # handler keeps the typed serialization schema intact — never a
        # degraded generic object in the published OpenAPI surface (an
        # annotated return type here would replace it).
        dump = handler(self)
        if dump.get("reasoning_effort") is None:
            dump.pop("reasoning_effort", None)
        return dump


class RoleRuntimeConfiguration(BaseModel):
    """The whole ``runtime_config`` mapping shape of a workflow role binding.

    An object keyed by concrete adapter; v1 has exactly the ``cline`` entry.
    Unknown top-level keys are rejected, so there is no empty-object
    representation of the unconfigured state — that state is the whole value
    being absent (``None``/SQL NULL).
    """

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)

    cline: ClineRuntimeConfiguration


def validate_role_runtime_config(value: object) -> Mapping[str, object] | None:
    """Validate a candidate ``runtime_config`` and return its canonical form.

    The single authoritative validation shared by every layer that accepts a
    runtime configuration (the role-binding PUT service and the wire schema
    reuse the same models rather than reimplementing field rules). ``None``
    is the valid unconfigured state. Any non-``None`` value that is not the
    exact nested Cline shape raises ``ValueError`` with a safe message — the
    raw value is never echoed. The returned mapping is exactly what jsonb
    stores: an unset (absent or null) reasoning effort canonicalizes to
    omission, so pair-only mappings, historical snapshots, and same-value
    no-op writes stay byte-identical.
    """
    if value is None:
        return None
    try:
        parsed = RoleRuntimeConfiguration.model_validate(
            dict(value) if isinstance(value, Mapping) else value
        )
    except ValidationError as error:
        raise ValueError(
            "runtime_config must be null or the adapter-specific nested "
            "configuration shape (a complete, nonblank Cline provider/model "
            "pair under the 'cline' key with an optional supported "
            "reasoning_effort level and no unknown fields)"
        ) from error
    return parsed.model_dump()


def parse_cline_runtime_config(value: object) -> ClineRuntimeConfiguration | None:
    """Parse a durable ``runtime_config`` into the typed Cline configuration.

    ``None`` returns ``None`` — the honest unconfigured state a caller fails
    closed on before any construction effect. Any non-``None`` value that is
    not the exact nested Cline shape raises ``ValueError`` with a safe
    message: stored configuration is validated at write time, so a parse
    failure here is a durable-state invariant failure, never a substitution
    opportunity.
    """
    if value is None:
        return None
    try:
        parsed = RoleRuntimeConfiguration.model_validate(
            dict(value) if isinstance(value, Mapping) else value
        )
    except ValidationError as error:
        raise ValueError(
            "the stored workflow role runtime configuration is not a valid "
            "adapter-specific configuration shape"
        ) from error
    return parsed.cline


def cline_provider_model_pair(value: object) -> tuple[str | None, str | None]:
    """Tolerantly interpret durable runtime configuration as the Cline pair.

    The read-side interpretation helper for historical/observational
    projections: absent, unconfigured, or invalid configurations honestly
    read ``(None, None)`` — never raised, never substituted from live
    Workspace settings. A valid configured value returns the captured pair
    verbatim.
    """
    try:
        parsed = parse_cline_runtime_config(value)
    except ValueError:
        return None, None
    if parsed is None:
        return None, None
    return parsed.provider, parsed.model
