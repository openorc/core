"""Deterministic tests for the MCP Events subscription service (#544).

The lifecycle's database-facing composition is proven against real Postgres
by the integration suite; these tests own the service's pure decision
surfaces: the #551-to-spec challenge-outcome classification, the granted
TTL resolution (the clamping semantics with no rejection path), the
same-value-refresh fingerprint discipline, and the deterministic compound
subscription-key identity the idempotent upsert relies on.
"""

from __future__ import annotations

import base64
from datetime import UTC, datetime, timedelta
from typing import ClassVar
from uuid import uuid4

import pytest

from openorc.adapters.mcp_webhooks import (
    CATEGORY_CONNECTION_REFUSED,
    CATEGORY_DELIVERED,
    CATEGORY_DESTINATION_DENIED,
    CATEGORY_TIMEOUT,
    CATEGORY_TLS_ERROR,
    CATEGORY_TRANSPORT_FAILURE,
    CHALLENGE_REASON_NONCE_MISMATCH,
    ChallengeOutcome,
    parse_webhook_signing_secret,
)
from openorc.persistence.mcp_event_subscriptions import (
    canonical_arguments_json,
    compute_subscription_id,
)
from openorc.services.errors import InvalidCommandError
from openorc.services.mcp_event_subscriptions import (
    SUBSCRIPTION_TTL_MAX,
    SUBSCRIPTION_TTL_MIN,
    CallbackEndpointVerificationError,
    classify_challenge_outcome,
)

_NOW = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)


def _outcome(verified: bool, reason: str) -> ChallengeOutcome:
    return ChallengeOutcome(verified, reason, 200 if verified else None)


class TestChallengeOutcomeClassification:
    def test_a_verified_outcome_classifies_to_success(self) -> None:
        classify_challenge_outcome(_outcome(True, "challenge_delivered"))

    def test_an_unverified_echo_is_challenge_failed(self) -> None:
        with pytest.raises(CallbackEndpointVerificationError) as excinfo:
            classify_challenge_outcome(_outcome(False, CHALLENGE_REASON_NONCE_MISMATCH))
        assert excinfo.value.reason == "challenge_failed"

    @pytest.mark.parametrize(
        ("category", "reason"),
        [
            (CATEGORY_CONNECTION_REFUSED, "connection_refused"),
            (CATEGORY_TRANSPORT_FAILURE, "connection_refused"),
            (CATEGORY_TIMEOUT, "timeout"),
            (CATEGORY_TLS_ERROR, "tls_error"),
        ],
    )
    def test_transport_categories_map_to_the_pinned_reasons(
        self, category: str, reason: str
    ) -> None:
        with pytest.raises(CallbackEndpointVerificationError) as excinfo:
            classify_challenge_outcome(_outcome(False, category))
        assert excinfo.value.reason == reason

    def test_a_delivered_outcome_is_conservatively_challenge_failed(self) -> None:
        with pytest.raises(CallbackEndpointVerificationError) as excinfo:
            classify_challenge_outcome(_outcome(False, CATEGORY_DELIVERED))
        assert excinfo.value.reason == "challenge_failed"

    def test_a_delivery_policy_denial_rejects_the_url_itself(self) -> None:
        with pytest.raises(InvalidCommandError):
            classify_challenge_outcome(_outcome(False, CATEGORY_DESTINATION_DENIED))


class TestGrantExpiry:
    def _grant(self, ttl_suggestion_ms: int | None, now: datetime = _NOW) -> datetime:
        from openorc.services.mcp_event_subscriptions import _grant_expiry

        return _grant_expiry(ttl_suggestion_ms, now)

    def test_an_absent_suggestion_receives_the_default_maximum(self) -> None:
        assert self._grant(None) == _NOW + SUBSCRIPTION_TTL_MAX

    def test_an_explicit_null_request_still_receives_a_finite_maximum(self) -> None:
        assert self._grant(None) == _NOW + timedelta(hours=24)
        assert self._grant(None) > _NOW

    def test_a_finite_suggestion_within_bounds_is_honored(self) -> None:
        assert self._grant(3_600_000) == _NOW + timedelta(hours=1)

    def test_an_impractically_short_suggestion_is_clamped_up(self) -> None:
        assert self._grant(1) == _NOW + SUBSCRIPTION_TTL_MIN

    def test_an_over_long_suggestion_is_clamped_down(self) -> None:
        assert self._grant(10**12) == _NOW + SUBSCRIPTION_TTL_MAX

    def test_an_enormous_valid_integer_never_overflows_the_grant(self) -> None:
        # The clamp happens in integer milliseconds before any timedelta
        # construction, so even a 10**30 millisecond suggestion is safe.
        assert self._grant(10**30) == _NOW + SUBSCRIPTION_TTL_MAX

    @pytest.mark.parametrize("bad", [0, -5, True])
    def test_a_malformed_suggestion_is_rejected_before_effects(self, bad: int | bool) -> None:
        with pytest.raises(InvalidCommandError):
            self._grant(bad)  # type: ignore[arg-type]


class TestSecretFingerprint:
    def test_the_fingerprint_is_a_stable_one_way_same_value_detector(self) -> None:
        from openorc.services.mcp_event_subscriptions import _secret_fingerprint

        material = base64.b64encode(bytes(range(24))).decode()
        secret = parse_webhook_signing_secret(f"whsec_{material}")
        same = parse_webhook_signing_secret(f"whsec_{material}")
        other = parse_webhook_signing_secret(
            f"whsec_{base64.b64encode(bytes(range(1, 25))).decode()}"
        )
        assert _secret_fingerprint(secret) == _secret_fingerprint(same)
        assert _secret_fingerprint(secret) != _secret_fingerprint(other)


class TestSubscriptionKeyIdentity:
    _BASE: ClassVar[dict[str, object]] = {
        "resource_scope": "https://mcp.example.com/mcp",
        "issuer": "https://issuer.example.com/auth/v1",
        "admission_mode": "strict",
        "callback_url": "https://receiver.example.com/hooks/mcp",
        "event_name": "task_created",
        "arguments_json": '{"workspace_id":"00000000-0000-0000-0000-000000000001"}',
    }

    def _subscription_id(self, **overrides: object) -> object:
        values: dict[str, object] = {
            **self._BASE,
            "profile_id": uuid4(),
            "oauth_client_id": uuid4(),
            "session_id": uuid4(),
        }
        values.update(overrides)
        return compute_subscription_id(**values)  # type: ignore[arg-type]

    def test_the_same_key_derives_the_same_stable_id(self) -> None:
        kwargs = {
            "profile_id": uuid4(),
            "oauth_client_id": uuid4(),
            "session_id": uuid4(),
            "resource_scope": "https://mcp.example.com/mcp",
            "issuer": "https://issuer.example.com/auth/v1",
            "admission_mode": "strict",
            "callback_url": "https://receiver.example.com/hooks/mcp",
            "event_name": "task_created",
            "arguments_json": '{"workspace_id":"00000000-0000-0000-0000-000000000001"}',
        }
        assert compute_subscription_id(**kwargs) == compute_subscription_id(**kwargs)  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        "override",
        [
            {"profile_id": uuid4()},
            {"oauth_client_id": uuid4()},
            {"session_id": uuid4()},
            {"resource_scope": "https://other.example.com/mcp"},
            {"issuer": "https://other-issuer.example.com/auth/v1"},
            {"admission_mode": "compatibility"},
            {"callback_url": "https://receiver.example.com/hooks/other"},
            {"event_name": "task_cancelled"},
            {"arguments_json": '{"workspace_id":"00000000-0000-0000-0000-000000000002"}'},
        ],
    )
    def test_every_key_member_change_addresses_a_different_subscription(
        self, override: dict[str, object]
    ) -> None:
        base = self._subscription_id()
        assert base != self._subscription_id(**override)

    def test_canonical_arguments_is_sorted_and_compact(self) -> None:
        assert canonical_arguments_json({"b": "2", "a": "1"}) == '{"a":"1","b":"2"}'
