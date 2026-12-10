"""Connection and workflow role binding domain models.

A Connection is one configured agent-runtime route within one Workspace. A
WorkflowRoleBinding is the mutable per-role runtime configuration that points
a workflow role (Producer or Reviewer) at a Connection.

- Raw OpenOrc-owned credentials never appear in these models. OpenOrc-owned
  authentication is represented only through the nullable, opaque
  ``auth_reference`` boundary: ``None`` means no OpenOrc-owned auth reference
  is currently configured; a non-empty string means one has been supplied.
  Validation, expiry, revocation, health, and authentication lifecycle state
  belong to later functionality that can actually determine those facts, so
  no speculative auth status vocabulary exists.
- ``enabled`` is the Owner-controlled eligibility switch: OpenOrc is
  permitted to use the Connection. It says nothing about runtime reachability,
  health, initialization, READY, or WORKING state.
- ``session_capacity`` is Owner-configured OpenOrc admission control, scoped
  to the Connection and never discovered from the runtime. The default of 1
  is deliberate: concurrency must be explicitly enabled by the Owner.
- ``owner_editable`` is the runtime-neutral configuration-authority fact
  (issue #483): whether ordinary Owner configuration may mutate the
  Connection at all. The default ``True`` is the established
  bring-your-own behavior; ``False`` marks a wholly operator-configured
  Connection that only trusted server-internal provisioning code may
  create, maintain, or remove. It is independent of adapter type,
  eligibility, reachability, and credentials, and it carries no
  managed-runtime or infrastructure identity.
- ``retired`` is the runtime-neutral permanent-decommissioning fact (issue
  #486): whether the trusted server-side configuration authority has finished
  its external cleanup for this Connection and released its protection
  against aggregate deletion. The default ``False`` keeps every existing row
  and ordinary creation non-retired, and no operational state (disabled,
  disconnected, uninitialized, temporarily unreachable, permission-revoked)
  ever implies retirement — retirement is established only by the explicit
  trusted retirement operation. It is independent of ``owner_editable``
  (protection) and ``enabled`` (eligibility), is never an Owner-writable
  field, and is irreversible: a retired row is permanently protected,
  disabled, and credential-free while its identity and historical references
  remain.
- ``safe_config`` is the non-secret Owner configuration container with
  canonical JSON-object semantics: string keys at every level, JSON-representable
  values only, sequences normalized to lists, and nothing relying on silent
  key coercion. The domain validates canonical structure only; the concrete
  adapter configuration schema defines the allowed v1 fields (issue #188):
  ``repository_base`` plus an optional, adapter-validated Cline
  ``control_endpoint`` — the reachable control endpoint the Core process
  reaches through the public SDK, whose absence means a stored-but-not-
  attachable Connection until the Owner configures it. No endpoint value is
  ever invented for legacy rows. Secret material never belongs here, and
  parsing the endpoint URL is never a safety property: a syntactically valid
  endpoint says nothing about where it leads, and the Core SDK attachment
  performs no application-level egress/SSRF screening — protecting internal
  services from Owner-configured endpoints is a deployment-operator
  obligation (infrastructure isolation and network controls, issue #190).
- Exactly one binding exists per ``(Workspace, role)`` in v1 (no runtime
  pools, no failover). Producer and Reviewer bindings are independent and may
  reference the same Connection or separate Connections. The per-role runtime
  configuration (issue #433) is the nullable adapter-specific
  ``runtime_config`` mapping plus the nullable Owner-authored role-prompt
  Markdown override — configuration authority, deliberately distinct from the
  TaskAgentSession's nullable runtime-reported provenance observations. The
  domain carries ``runtime_config`` as an opaque canonical JSON-object
  mapping without depending on any adapter's fields: the concrete adapter
  (v1: the Cline integration, ``openorc.adapters.cline.runtime_config``)
  owns the authoritative typed schema and validates compatibility through it.
  ``role_prompt_override`` is ``None`` (use
  OpenOrc's current shipped default for the role) or stored and passed verbatim: Core never
  parses, classifies, or reasons about its prose, and the shipped default
  prompt bodies remain OpenOrc-owned code assets never materialized into
  persistence. No provider catalog, generic settings framework, prompt
  hash/version/history, or effective-config-snapshot interaction exists:
  editing these values is live Workspace configuration that never rewrites
  an already-resident runtime incarnation.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, fields
from datetime import datetime
from enum import StrEnum
from math import isinf, isnan
from types import MappingProxyType
from uuid import UUID

__all__ = [
    "AdapterType",
    "Connection",
    "ConnectionDomainError",
    "WorkflowRole",
    "WorkflowRoleBinding",
    "canonical_runtime_config",
    "canonical_safe_config",
]


class ConnectionDomainError(Exception):
    """Raised when a Connection or WorkflowRoleBinding invariant is violated."""


class WorkflowRole(StrEnum):
    """The two workflow roles that consume runtime bindings in v1."""

    PRODUCER = "producer"
    REVIEWER = "reviewer"


class AdapterType(StrEnum):
    """The agent-runtime adapter a Connection routes to. v1: Cline only."""

    CLINE = "cline"


@dataclass(frozen=True, slots=True)
class Connection:
    """One configured agent-runtime route within one Workspace.

    Configuration and routing metadata only: this object carries no runtime
    credentials and no authentication lifecycle state. OpenOrc-owned auth is
    represented solely by the opaque nullable ``auth_reference``.
    """

    id: UUID
    workspace_id: UUID
    adapter: AdapterType
    name: str
    safe_config: Mapping[str, object]
    session_capacity: int
    enabled: bool
    owner_editable: bool
    auth_reference: str | None
    created_at: datetime
    updated_at: datetime
    retired: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ConnectionDomainError("Connection.name must be a non-empty string")
        if isinstance(self.session_capacity, bool) or not isinstance(self.session_capacity, int):
            raise ConnectionDomainError(
                "Connection.session_capacity must be a positive integer "
                "(Owner-configured admission control)"
            )
        if self.session_capacity <= 0:
            raise ConnectionDomainError(
                f"Connection.session_capacity must be positive, got {self.session_capacity}"
            )
        if not isinstance(self.enabled, bool):
            raise ConnectionDomainError("Connection.enabled must be a boolean")
        if not isinstance(self.owner_editable, bool):
            raise ConnectionDomainError(
                "Connection.owner_editable must be a boolean (the runtime-neutral "
                "configuration-authority fact, never a runtime or infrastructure state)"
            )
        if not isinstance(self.retired, bool):
            raise ConnectionDomainError(
                "Connection.retired must be a boolean (the permanent-decommissioning "
                "fact, established only by trusted server-internal retirement)"
            )
        if self.auth_reference is not None and (
            not isinstance(self.auth_reference, str) or not self.auth_reference.strip()
        ):
            raise ConnectionDomainError(
                "Connection.auth_reference must be None or a non-empty opaque reference "
                "(NULL means no OpenOrc-owned auth reference is configured)"
            )
        object.__setattr__(self, "safe_config", canonical_safe_config(self.safe_config))


@dataclass(frozen=True, slots=True)
class WorkflowRoleBinding:
    """Mutable per-role runtime configuration within one Workspace.

    Exactly one binding per ``(workspace_id, role)`` in v1. The routed
    Connection plus the nullable adapter-specific ``runtime_config`` mapping
    and the nullable Owner-authored role-prompt Markdown override are the
    binding's whole shape: live, typed Workspace configuration — no runtime
    pools, no provider/model catalog, and no generic settings framework.
    """

    id: UUID
    workspace_id: UUID
    role: WorkflowRole
    connection_id: UUID
    runtime_config: Mapping[str, object] | None
    role_prompt_override: str | None
    created_at: datetime
    updated_at: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.role, WorkflowRole):
            raise ConnectionDomainError(
                "WorkflowRoleBinding.role must be a WorkflowRole (producer or reviewer)"
            )
        # The runtime configuration is adapter-specific construction
        # configuration the domain carries as an opaque canonical mapping: it
        # is None (the valid unconfigured state) or a canonical JSON object.
        # Concrete adapter field rules are validated through the owning
        # adapter's schema, never duplicated here.
        if self.runtime_config is not None:
            object.__setattr__(
                self, "runtime_config", canonical_runtime_config(self.runtime_config)
            )
        if self.role_prompt_override is not None and not isinstance(self.role_prompt_override, str):
            raise ConnectionDomainError(
                "WorkflowRoleBinding.role_prompt_override must be None (use the "
                "current shipped default for this role) or the Owner's verbatim "
                "Markdown override"
            )


def canonical_runtime_config(value: Mapping[str, object]) -> Mapping[str, object]:
    """Canonicalize a binding's opaque adapter-specific runtime configuration.

    Canonical JSON-object semantics, identical in shape to Connection
    ``safe_config``: string keys at every level, JSON-representable values
    only, sequences normalized to lists, and nothing relying on silent key
    coercion. This validates canonical form only — the concrete adapter
    configuration schema defines and validates the allowed fields through the
    adapter-owned contract (issue #433).
    """
    if not isinstance(value, Mapping):
        raise ConnectionDomainError(
            "WorkflowRoleBinding.runtime_config must be None (unconfigured) "
            "or a canonical JSON object mapping"
        )
    canonical: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise ConnectionDomainError(
                "WorkflowRoleBinding.runtime_config keys must be strings at "
                "every level (canonical JSON object keys)"
            )
        try:
            canonical[key] = _canonical_json_value(item)
        except ConnectionDomainError as error:
            raise ConnectionDomainError(
                f"WorkflowRoleBinding.runtime_config values must be canonical JSON ({error})"
            ) from error
    return MappingProxyType(canonical)


def canonical_safe_config(value: object) -> Mapping[str, object]:
    """Canonicalize a Connection's non-secret configuration container.

    Canonical JSON-object semantics: the value must be a mapping with string
    keys at every level, and every value must be JSON-representable — nested
    mappings, sequences, and scalars only. Sequences normalize to lists
    (tuples do not silently survive), NaN/Infinity are rejected, and nothing
    relies on silent key coercion. The returned frozen view is exactly what
    jsonb stores and what a reload reads back. This validates canonical form,
    not credential safety: the contract is that secret material does not
    belong in this container at all, and concrete adapter configuration
    schemas enforce allowed fields when they exist.
    """
    if not isinstance(value, Mapping):
        raise ConnectionDomainError("Connection.safe_config must be a mapping")
    canonical: dict[str, object] = {}
    for key, item in value.items():
        if not isinstance(key, str):
            raise ConnectionDomainError(
                "Connection.safe_config keys must be strings at every level "
                "(canonical JSON object keys)"
            )
        canonical[key] = _canonical_json_value(item)
    return MappingProxyType(canonical)


def _canonical_json_value(value: object) -> object:
    """Return the canonical JSON representation of one configuration value.

    Raises container-neutral messages so both callers (Connection
    ``safe_config`` and the binding's ``runtime_config``) can wrap them with
    their own container context.
    """
    if isinstance(value, Mapping):
        nested: dict[str, object] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise ConnectionDomainError(
                    "keys must be strings at every level (canonical JSON object keys)"
                )
            nested[key] = _canonical_json_value(item)
        return nested
    if isinstance(value, (list, tuple)):
        return [_canonical_json_value(item) for item in value]
    if isinstance(value, (str, bool, int, float)) or value is None:
        if isinstance(value, float) and (isnan(value) or isinf(value)):
            raise ConnectionDomainError("NaN and Infinity are not JSON")
        return value
    raise ConnectionDomainError(
        "values must be JSON-representable "
        f"(mapping, sequence, string, number, boolean, or null); got {type(value).__name__}"
    )


def connection_field_names() -> frozenset[str]:
    """Return the exact field set a Connection exposes.

    Lets tests prove ordinary persistence objects expose no raw-secret field:
    OpenOrc-owned authentication appears only through the opaque nullable
    ``auth_reference`` boundary.
    """
    return frozenset(field.name for field in fields(Connection))


def workflow_role_binding_field_names() -> frozenset[str]:
    """Return the exact field set a WorkflowRoleBinding exposes."""
    return frozenset(field.name for field in fields(WorkflowRoleBinding))
