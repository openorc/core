"""Focused tests for the authoritative Cline runtime configuration schema
(issue #433).

Field-level semantics are tested at the owning schema/adapter only: generic
layers test configuration transport, authorization, and persistence without
duplicating these cases. The schema accepts a complete pair or the unconfigured
state, rejects representative invalid/incompatible configuration, preserves
the opaque identifiers verbatim, and never requires live runtime access,
native inventory membership, or inference readiness to save a selection.
"""

from __future__ import annotations

import pytest

from openorc.adapters.cline.runtime_config import (
    ClineRuntimeConfiguration,
    ReasoningEffortPreference,
    RoleRuntimeConfiguration,
    cline_provider_model_pair,
    parse_cline_runtime_config,
    validate_role_runtime_config,
)

_COMPLETE = {"cline": {"provider": "anthropic", "model": "example-model-id"}}


def test_a_complete_pair_validates_and_round_trips_verbatim() -> None:
    canonical = validate_role_runtime_config(dict(_COMPLETE))
    assert canonical == _COMPLETE
    parsed = parse_cline_runtime_config(canonical)
    assert parsed == ClineRuntimeConfiguration(provider="anthropic", model="example-model-id")
    # Opaque identifiers are preserved verbatim — no normalization, no
    # vocabulary, no catalog validation.
    weird = {"cline": {"provider": "  spaced/id ⚡ ", "model": "ünicode-model"}}
    assert validate_role_runtime_config(dict(weird)) == weird
    assert parse_cline_runtime_config(dict(weird)) == ClineRuntimeConfiguration(
        provider="  spaced/id ⚡ ", model="ünicode-model"
    )


def test_the_unconfigured_state_is_valid() -> None:
    assert validate_role_runtime_config(None) is None
    assert parse_cline_runtime_config(None) is None
    assert cline_provider_model_pair(None) == (None, None)


@pytest.mark.parametrize(
    "invalid",
    [
        "cline",
        1,
        True,
        1.5,
        ["cline"],
        ("a",),
        {},
        {"cline": None},
        {"cline": {}},
        {"cline": {"provider": "provider-id-only"}},
        {"cline": {"model": "model-id-only"}},
        {"cline": {"provider": "", "model": "m"}},
        {"cline": {"provider": "   ", "model": "m"}},
        {"cline": {"provider": "p", "model": ""}},
        {"cline": {"provider": 1, "model": "m"}},
        {"cline": {"provider": "p", "model": True}},
        {"cline": {"provider": "p", "model": "m", "extra": 1}},
        {"cline": {"provider": "p", "model": "m", "system_prompt": "x"}},
        {"cline": {"provider": "p"}, "model": "m"},
        {"cline": {"provider": "p", "model": "m"}, "unknown": {}},
        {"other": {"provider": "p", "model": "m"}},
    ],
)
def test_representative_invalid_configuration_is_rejected(invalid: object) -> None:
    with pytest.raises(ValueError):
        validate_role_runtime_config(invalid)
    with pytest.raises(ValueError):
        parse_cline_runtime_config(invalid)


def test_the_pair_helper_interprets_tolerantly() -> None:
    assert cline_provider_model_pair(dict(_COMPLETE)) == ("anthropic", "example-model-id")
    assert cline_provider_model_pair({"cline": {"provider": "p", "model": "m"}}) == ("p", "m")
    # Absent, unconfigured, and invalid shapes honestly read unknown.
    assert cline_provider_model_pair(None) == (None, None)
    assert cline_provider_model_pair({}) == (None, None)
    assert cline_provider_model_pair({"cline": None}) == (None, None)
    assert cline_provider_model_pair({"other": {}}) == (None, None)
    assert cline_provider_model_pair("garbage") == (None, None)
    assert cline_provider_model_pair({"cline": {"provider": 1, "model": "m"}}) == (None, None)


def test_canonical_output_is_the_exact_jsonb_shape() -> None:
    # The validated canonical mapping is exactly what jsonb stores and what a
    # reload reads back — a plain dict of plain strings.
    canonical = validate_role_runtime_config(dict(_COMPLETE))
    assert isinstance(canonical, dict)
    assert canonical["cline"] == {"provider": "anthropic", "model": "example-model-id"}
    # A canonicalized value revalidates identically (idempotent).
    assert validate_role_runtime_config(canonical) == canonical
    assert RoleRuntimeConfiguration.model_validate(canonical).cline == (
        ClineRuntimeConfiguration(provider="anthropic", model="example-model-id")
    )


@pytest.mark.parametrize("effort", ["none", "minimal", "low", "medium", "high", "xhigh", "max"])
def test_a_supported_reasoning_effort_round_trips_verbatim(
    effort: ReasoningEffortPreference,
) -> None:
    value = {"cline": {"provider": "p", "model": "m", "reasoning_effort": effort}}
    canonical = validate_role_runtime_config(dict(value))
    assert canonical == value
    assert validate_role_runtime_config(canonical) == canonical
    parsed = parse_cline_runtime_config(canonical)
    assert parsed == ClineRuntimeConfiguration(provider="p", model="m", reasoning_effort=effort)
    # The tolerant pair helper is unaffected by the optional preference.
    assert cline_provider_model_pair(canonical) == ("p", "m")


@pytest.mark.parametrize("unset", [None, "absent"])
def test_an_unset_reasoning_effort_canonicalizes_to_omission(unset: object) -> None:
    # Absent and null are equivalent and canonicalize to omission (issue
    # #435): pair-only mappings and historical snapshots stay valid, and a
    # same-value write stays a no-op.
    if unset == "absent":
        value = {"cline": {"provider": "p", "model": "m"}}
    else:
        value = {"cline": {"provider": "p", "model": "m", "reasoning_effort": None}}
    # Both forms canonicalize to the exact pair-only shape.
    assert validate_role_runtime_config(dict(value)) == {"cline": {"provider": "p", "model": "m"}}
    parsed = parse_cline_runtime_config(dict(value))
    assert parsed == ClineRuntimeConfiguration(provider="p", model="m")


@pytest.mark.parametrize(
    "invalid",
    [
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": "ultra"}},
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": "None"}},
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": ""}},
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": 1}},
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": True}},
        {"cline": {"provider": "p", "model": "m", "reasoning_effort": ["high"]}},
    ],
)
def test_representative_invalid_reasoning_efforts_are_rejected(invalid: object) -> None:
    with pytest.raises(ValueError):
        validate_role_runtime_config(invalid)
    with pytest.raises(ValueError):
        parse_cline_runtime_config(invalid)


def test_saving_a_selection_requires_no_live_runtime_access() -> None:
    # The authoritative schema is a pure validation boundary: it touches no
    # runtime, performs no inventory membership check, and probes no
    # inference readiness. The symbols are importable and usable without any
    # adapter wiring at all.
    assert validate_role_runtime_config(
        {"cline": {"provider": "never-seen-provider", "model": "never-seen-model"}}
    ) == {"cline": {"provider": "never-seen-provider", "model": "never-seen-model"}}
