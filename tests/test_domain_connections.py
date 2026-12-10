"""Domain tests for Connection and WorkflowRoleBinding (issue #20).

Ordinary deterministic tests: no database, no network. These prove the
domain invariants that later persistence/API behavior inherits: Owner-configured
capacity admission, the boolean eligibility switch, the opaque nullable
authentication-reference boundary, the retired Connection-level reported
observations (issue #188), structural-only safe-config validation, and the
honest binding shape.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from openorc.domain.connections import (
    AdapterType,
    Connection,
    ConnectionDomainError,
    WorkflowRole,
    WorkflowRoleBinding,
    connection_field_names,
    workflow_role_binding_field_names,
)


def _connection(**overrides: Any) -> Connection:
    values: dict[str, Any] = {
        "id": uuid4(),
        "workspace_id": uuid4(),
        "adapter": AdapterType("cline"),
        "name": "primary cline hub",
        "safe_config": {"base_url": "https://hub.example.com"},
        "session_capacity": 1,
        "enabled": True,
        "owner_editable": True,
        "auth_reference": None,
        "created_at": datetime(2026, 9, 17, 8, 0, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 9, 17, 8, 0, 0, tzinfo=UTC),
    }
    values.update(overrides)
    return Connection(**values)


def test_vocabulary_values_are_the_persisted_text_values() -> None:
    assert WorkflowRole.PRODUCER == "producer"
    assert WorkflowRole.REVIEWER == "reviewer"
    # AdapterType carries exactly the one v1 adapter vocabulary value.
    assert AdapterType("cline").value == "cline"
    assert [member.value for member in AdapterType] == ["cline"]


@pytest.mark.parametrize("bad_capacity", [0, -1, -100])
def test_session_capacity_must_be_positive(bad_capacity: int) -> None:
    with pytest.raises(ConnectionDomainError):
        _connection(session_capacity=bad_capacity)


@pytest.mark.parametrize("bad_capacity", [True, False, 1.0, "2", None])
def test_session_capacity_must_be_an_integer_not_bool_or_other(bad_capacity: Any) -> None:
    # Owner-configured admission control is a plain integer; booleans are
    # rejected even though bool subclasses int.
    with pytest.raises(ConnectionDomainError):
        _connection(session_capacity=bad_capacity)


def test_capacity_beyond_the_default_is_explicit_owner_configuration() -> None:
    connection = _connection(session_capacity=4)
    assert connection.session_capacity == 4


def test_name_must_be_non_empty() -> None:
    with pytest.raises(ConnectionDomainError):
        _connection(name="   ")


@pytest.mark.parametrize("bad_enabled", [1, 0, "true", None])
def test_enabled_must_be_a_boolean(bad_enabled: Any) -> None:
    # The eligibility switch is a plain boolean: it never encodes runtime
    # reachability, health, or lifecycle state.
    with pytest.raises(ConnectionDomainError):
        _connection(enabled=bad_enabled)


@pytest.mark.parametrize("bad_owner_editable", [1, 0, "true", None])
def test_owner_editable_must_be_a_boolean(bad_owner_editable: Any) -> None:
    # The configuration-authority fact is a plain boolean: a runtime-neutral
    # protection fact, never a runtime state, infrastructure identity, or
    # numeric privilege level.
    with pytest.raises(ConnectionDomainError):
        _connection(owner_editable=bad_owner_editable)


def test_owner_editable_defaults_through_the_ordinary_shape() -> None:
    # The established bring-your-own shape is owner-editable; the protected
    # variant is constructed explicitly by trusted provisioning only.
    assert _connection().owner_editable is True
    assert _connection(owner_editable=False).owner_editable is False


def test_auth_reference_is_none_or_a_non_empty_opaque_string() -> None:
    assert _connection().auth_reference is None
    opaque = "vault://openorc/connection-auth/9f1c"
    assert _connection(auth_reference=opaque).auth_reference == opaque


@pytest.mark.parametrize("bad_reference", ["", "   "])
def test_auth_reference_rejects_blank_strings(bad_reference: str) -> None:
    # NULL is the "none configured" sentinel; a blank string would blur it.
    with pytest.raises(ConnectionDomainError):
        _connection(auth_reference=bad_reference)


def _binding(role: WorkflowRole = WorkflowRole.PRODUCER, **overrides: Any) -> WorkflowRoleBinding:
    values: dict[str, Any] = {
        "id": uuid4(),
        "workspace_id": uuid4(),
        "role": role,
        "connection_id": uuid4(),
        "runtime_config": None,
        "role_prompt_override": None,
        "created_at": datetime(2026, 9, 17, 8, 0, 0, tzinfo=UTC),
        "updated_at": datetime(2026, 9, 17, 8, 0, 0, tzinfo=UTC),
    }
    values.update(overrides)
    return WorkflowRoleBinding(**values)


@pytest.mark.parametrize("retired_field", ["reported_provider", "reported_model"])
def test_connection_level_reported_observations_are_retired(retired_field: str) -> None:
    # The Phase 1 Connection-level reported_provider/reported_model placeholder
    # observations are retired (issue #188): the domain no longer represents
    # them, and optional runtime-reported provenance lives only on
    # TaskAgentSession. Constructing a Connection with one fails closed.
    with pytest.raises(TypeError):
        _connection(**{retired_field: "whatever-runtime-said"})  # type: ignore[arg-type]


def test_safe_config_accepts_structurally_valid_json_content() -> None:
    config = {"base_url": "https://hub.example.com", "nested": {"flags": [1, 2, 3]}}
    connection = _connection(safe_config=config)
    assert dict(connection.safe_config) == config


def test_safe_config_rejects_non_json_serializable_content() -> None:
    with pytest.raises(ConnectionDomainError):
        _connection(safe_config={"bad": {1, 2}})


def test_safe_config_rejects_non_json_numbers() -> None:
    # jsonb storage does not accept NaN/Infinity; canonical JSON rejects
    # them here rather than at the database boundary.
    with pytest.raises(ConnectionDomainError):
        _connection(safe_config={"ratio": float("nan")})


@pytest.mark.parametrize("bad_config", [{1: "a"}, {None: "a"}, {"nested": {2: "b"}}])
def test_safe_config_requires_string_keys_at_every_level(bad_config: dict[Any, Any]) -> None:
    # Canonical JSON-object semantics: keys are strings everywhere. Nothing
    # relies on json's silent key coercion ({"1": ...} would change what the
    # caller sent).
    with pytest.raises(ConnectionDomainError):
        _connection(safe_config=bad_config)


def test_safe_config_normalizes_sequences_to_lists() -> None:
    # Canonical representation: tuples do not silently survive as tuples;
    # what is stored is exactly what a reload reads back.
    connection = _connection(safe_config={"flags": (1, 2), "nested": {"more": (3,)}})
    assert dict(connection.safe_config) == {"flags": [1, 2], "nested": {"more": [3]}}


def test_safe_config_rejects_non_json_value_types() -> None:
    with pytest.raises(ConnectionDomainError):
        _connection(safe_config={"raw": b"bytes"})


def test_safe_config_must_be_a_mapping() -> None:
    with pytest.raises(ConnectionDomainError):
        _connection(safe_config=["not", "a", "mapping"])  # type: ignore[arg-type]


def test_safe_config_view_is_immutable() -> None:
    connection = _connection(safe_config={"a": 1})
    with pytest.raises(TypeError):
        connection.safe_config["a"] = 2  # type: ignore[index]


def test_no_raw_secret_field_exists_on_domain_objects() -> None:
    # Ordinary persistence objects expose no raw-secret field. OpenOrc-owned
    # authentication is represented only through the opaque nullable
    # ``auth_reference`` boundary; everything else is routing/configuration/
    # observation metadata. The exact field sets are asserted so a future
    # raw-credential field cannot appear silently.
    assert connection_field_names() == frozenset(
        {
            "id",
            "workspace_id",
            "adapter",
            "name",
            "safe_config",
            "session_capacity",
            "enabled",
            "owner_editable",
            "auth_reference",
            "created_at",
            "updated_at",
            "retired",
        }
    )
    assert workflow_role_binding_field_names() == frozenset(
        {
            "id",
            "workspace_id",
            "role",
            "connection_id",
            "runtime_config",
            "role_prompt_override",
            "created_at",
            "updated_at",
        }
    )


def test_producer_and_reviewer_bindings_may_share_one_connection() -> None:
    workspace_id = uuid4()
    connection_id = uuid4()
    producer = _binding(
        WorkflowRole.PRODUCER, workspace_id=workspace_id, connection_id=connection_id
    )
    reviewer = _binding(
        WorkflowRole.REVIEWER, workspace_id=workspace_id, connection_id=connection_id
    )
    assert producer.connection_id == reviewer.connection_id
    assert producer.id != reviewer.id
    assert producer.role != reviewer.role


def test_producer_and_reviewer_bindings_may_use_separate_connections() -> None:
    workspace_id = uuid4()
    producer = _binding(WorkflowRole.PRODUCER, workspace_id=workspace_id, connection_id=uuid4())
    reviewer = _binding(WorkflowRole.REVIEWER, workspace_id=workspace_id, connection_id=uuid4())
    assert producer.connection_id != reviewer.connection_id


def test_binding_requires_a_workflow_role() -> None:
    with pytest.raises(ConnectionDomainError):
        _binding(role="producer")  # type: ignore[arg-type]


# --- per-role runtime configuration (issue #433) ------------------------------


def test_binding_runtime_config_may_be_configured() -> None:
    # The domain carries the adapter-specific configuration as an opaque
    # canonical mapping: no field rules, no vocabulary, no normalization of
    # adapter values — the concrete adapter schema owns those.
    config = {"cline": {"provider": "provider-id-1", "model": "model-id-x"}}
    binding = _binding(runtime_config=config)
    assert binding.runtime_config == config


def test_binding_runtime_config_may_remain_unconfigured() -> None:
    # An unconfigured binding is a valid configuration state: None is the
    # honest, representable state with no invented defaults.
    binding = _binding()
    assert binding.runtime_config is None


def test_binding_runtime_config_is_canonicalized() -> None:
    binding = _binding(runtime_config={"cline": {"provider": "p", "model": "m"}, "extra": ("a", 1)})
    assert binding.runtime_config == {"cline": {"provider": "p", "model": "m"}, "extra": ["a", 1]}


@pytest.mark.parametrize("bad", ["cline", 1, True, 1.5, ["cline"], ("a",)])
def test_binding_runtime_config_non_mapping_is_rejected(bad: Any) -> None:
    with pytest.raises(ConnectionDomainError):
        _binding(runtime_config=bad)  # type: ignore[arg-type]


def test_binding_runtime_config_non_string_keys_are_rejected() -> None:
    with pytest.raises(ConnectionDomainError):
        _binding(runtime_config={1: "x"})  # type: ignore[dict-item]


def test_binding_runtime_config_non_json_values_are_rejected() -> None:
    with pytest.raises(ConnectionDomainError):
        _binding(runtime_config={"cline": {"provider": "p", "model": "m"}, "bad": object()})  # type: ignore[dict-item]
    with pytest.raises(ConnectionDomainError):
        _binding(runtime_config={"cline": {"provider": "p", "model": "m"}, "bad": float("nan")})


def test_binding_role_prompt_override_is_none_or_any_verbatim_string() -> None:
    # NULL means the current shipped default applies. ANY non-NULL string —
    # including an empty or whitespace-only one — is the Owner's explicit
    # override, stored and passed verbatim; Core does not parse, classify,
    # or reason about the prose.
    assert _binding().role_prompt_override is None
    markdown = "# Producer instructions\n\n第二段落 ⚡"
    assert _binding(role_prompt_override=markdown).role_prompt_override == markdown
    assert _binding(role_prompt_override="").role_prompt_override == ""
    assert _binding(role_prompt_override="   ").role_prompt_override == "   "


def test_binding_role_prompt_override_non_string_is_rejected() -> None:
    with pytest.raises(ConnectionDomainError):
        _binding(role_prompt_override=123)  # type: ignore[arg-type]
