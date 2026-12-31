"""Deterministic protocol tests for the MCP Events extension (issue #544).

The tests drive the ACTUAL composed application (``create_app`` with the MCP
surface and the events extension applied through the SDK's public extension
seam) over real HTTP via the test client, with only the external-world edges
made deterministic: the Supabase Auth verifier is bound to an in-memory JWKS,
the admission seams are recorded fakes (the established issue #525 test
scaffolding), and the subscription lifecycle service is a recorded fake at
the focused transport↔service boundary. The wire behavior — the extension
negotiation advertisement, the exact ``events/list`` catalog conformance,
the params validation, the pinned error-code projection, the emit-only
result shapes, and ordinary tool coexistence — is the real SDK-plus-Core
integration behavior. The lifecycle's durable behavior is proven by the
integration suite and the service's pure decision surfaces by the
deterministic service tests.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Final
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from mcp_types import CLIENT_CAPABILITIES_META_KEY, PROTOCOL_VERSION_META_KEY

from openorc.services.errors import NotFoundError
from openorc.services.mcp_event_subscriptions import (
    CallbackEndpointVerificationError,
    EventNotInCatalogError,
    SubscriptionForbiddenError,
    SubscriptionGrant,
    SubscriptionKeyNotFoundError,
    SubscriptionQuotaExceededError,
)
from tests.test_api_mcp import (
    CLIENT_ID,
    MODERN_PROTOCOL_VERSION,
    PROJECT_URL,
    RESOURCE,
    _client_token,
    _mcp_client,
)

EVENTS_IDENTIFIER = "io.modelcontextprotocol/events"


@pytest.fixture()
def recorded_subscribe(monkeypatch: pytest.MonkeyPatch) -> RecordedSubscriptionService:
    """The transport↔service boundary fake: records and replays outcomes."""
    fake = RecordedSubscriptionService()
    import openorc.api.mcp.events.extension as extension_module

    monkeypatch.setattr(extension_module, "subscribe_mcp_event_webhook", fake.subscribe)
    monkeypatch.setattr(extension_module, "unsubscribe_mcp_event_webhook", fake.unsubscribe)
    return fake


class RecordedSubscriptionService:
    """Recording stand-in for the subscription lifecycle service seam."""

    def __init__(self) -> None:
        self.subscribe_calls: list[dict[str, Any]] = []
        self.unsubscribe_calls: list[dict[str, Any]] = []
        self.subscribe_error: Exception | None = None
        self.unsubscribe_error: Exception | None = None
        self.subscribe_renewed: bool = False

    def subscribe(self, _pool: object, **kwargs: Any) -> SubscriptionGrant:
        self.subscribe_calls.append(kwargs)
        if self.subscribe_error is not None:
            raise self.subscribe_error
        return SubscriptionGrant(
            subscription_id="01234567-89ab-cdef-0123-456789abcdef",
            refresh_before=datetime(2026, 12, 21, 12, 0, 0, tzinfo=UTC),
            renewed=self.subscribe_renewed,
        )

    def unsubscribe(self, _pool: object, **kwargs: Any) -> None:
        self.unsubscribe_calls.append(kwargs)
        if self.unsubscribe_error is not None:
            raise self.unsubscribe_error


def _events_request(
    method: str,
    token: str,
    params: dict[str, Any],
    *,
    request_id: int = 2,
    declared: bool = True,
) -> dict[str, Any]:
    # The per-request envelope's clientCapabilities is the SDK's public
    # capability surface: `declared` mirrors a Beta-declaring client, while
    # `declared=False` mirrors an earlier-draft client that never declares
    # the extension at all (issue #566's compatibility surface).
    capabilities = {"extensions": {EVENTS_IDENTIFIER: {}}} if declared else {}
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": method,
        "params": {
            "_meta": {
                PROTOCOL_VERSION_META_KEY: MODERN_PROTOCOL_VERSION,
                CLIENT_CAPABILITIES_META_KEY: capabilities,
            },
            **params,
        },
    }


_MISSING: Final[Any] = object()


def _events_headers(token: str, method: str, *, name: str | None = _MISSING) -> dict[str, str]:
    headers = {
        "Authorization": f"Bearer {token}",
        "MCP-Protocol-Version": MODERN_PROTOCOL_VERSION,
        "MCP-Method": method,
    }
    if name is not _MISSING and name is not None:
        # The pinned routing rule: the named events methods mirror
        # params.name as the Mcp-Name header (SEP-3415 / SEP-2243).
        headers["MCP-Name"] = name
    return headers


def _post(
    client: TestClient,
    token: str,
    method: str,
    params: dict[str, Any],
    *,
    request_id: int = 2,
    name: str | None = _MISSING,
    declared: bool = True,
) -> dict[str, Any]:
    if name is _MISSING:
        name = params.get("name") if isinstance(params.get("name"), str) else None
    response = client.post(
        "/mcp",
        json=_events_request(method, token, params, request_id=request_id, declared=declared),
        headers=_events_headers(token, method, name=name),
    )
    # A JSON-RPC error may surface as an HTTP-level 4xx (the transport's
    # own invalid-request semantics); the body carries the JSON-RPC outcome.
    return response.json()


def _subscribe_params(**overrides: Any) -> dict[str, Any]:
    params: dict[str, Any] = {
        "name": "task_created",
        "delivery": {
            "mode": "webhook",
            "url": "https://receiver.example.com/hooks/mcp",
            "secret": "whsec_" + _b64(bytes(range(24))),
        },
        "arguments": {"workspace_id": "11111111-1111-1111-1111-111111111111"},
    }
    params.update(overrides)
    return params


def _b64(raw: bytes) -> str:
    import base64

    return base64.b64encode(raw).decode()


_OUTCOME_LOGGER_NAME = "openorc.api.mcp.events.outcomes"


def _outcome_records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    """The captured subscription-outcome diagnostics (issue #614)."""
    return [record for record in caplog.records if record.name == _OUTCOME_LOGGER_NAME]


def _assert_no_sensitive_material(message: str) -> None:
    """No callback URL/host, secret material, or raw exception text ever
    appears in a subscription-outcome diagnostic."""
    assert "receiver.example.com" not in message
    assert "whsec_" not in message
    assert "hooks/mcp" not in message


class TestNegotiation:
    def test_server_discover_advertises_the_extension_with_empty_settings(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            response = client.post(
                "/mcp",
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "server/discover",
                    "params": {
                        "_meta": {
                            PROTOCOL_VERSION_META_KEY: MODERN_PROTOCOL_VERSION,
                            CLIENT_CAPABILITIES_META_KEY: {},
                        }
                    },
                },
                headers=_events_headers(token, "server/discover"),
            )
            assert response.status_code == 200
            capabilities = response.json()["result"]["capabilities"]
            assert capabilities["extensions"][EVENTS_IDENTIFIER] == {}


class TestEventsList:
    def test_the_catalog_is_the_complete_static_11_descriptor_list(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "events/list", {})
            result = payload["result"]
            assert result["resultType"] == "complete"
            assert "nextCursor" not in result
            events = result["events"]
            assert len(events) == 11
            names = [event["name"] for event in events]
            assert names[0] == "workspace_configuration_changed"
            assert all(event["delivery"] == ["webhook"] for event in events)
            assert all(event["inputSchema"]["additionalProperties"] is False for event in events)

    def test_a_client_supplied_cursor_is_rejected_not_paginated(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "events/list", {"cursor": "opaque"})
            assert payload["error"]["code"] == -32602


class TestSubscribe:
    def test_a_valid_subscribe_grants_the_pinned_emit_only_result(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "events/subscribe", _subscribe_params())
            result = payload["result"]
            assert result["id"] == "01234567-89ab-cdef-0123-456789abcdef"
            assert result["refreshBefore"] == "2026-12-21T12:00:00+00:00"
            assert result["cursor"] is None
            assert result["truncated"] is False
            assert result["resultType"] == "complete"

    def test_the_identity_comes_from_the_verified_admission_only(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        subject = uuid4()
        token = _client_token(key, aud=RESOURCE, subject=subject)
        with client:
            _post(client, token, "events/subscribe", _subscribe_params())
        principal = recorded_subscribe.subscribe_calls[0]["principal"]
        assert principal.profile_id == subject
        assert str(principal.oauth_client_id) == CLIENT_ID
        assert principal.resource_scope == RESOURCE
        assert principal.issuer == PROJECT_URL + "/auth/v1"
        assert principal.admission_mode == "strict"

    def test_an_unknown_event_name_is_the_pinned_not_found(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        caplog.set_level(logging.WARNING)
        with client:
            payload = _post(
                client, token, "events/subscribe", _subscribe_params(name="no_such_event")
            )
            error = payload["error"]
            assert error["code"] == -32023
            assert error["data"] == {"kind": "event"}
        # The handler's own handled refusal emits exactly one correlated
        # outcome diagnostic (issue #614): fixed failure outcome, the
        # method, and the existing pinned error code — no raw request data.
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        assert (
            records[0].getMessage().startswith("events/subscribe refused: code=-32023 request_id=")
        )

    def test_an_unsupported_delivery_mode_is_the_pinned_unsupported(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            params = _subscribe_params(
                delivery={
                    "mode": "push",
                    "url": "https://r.example.com/h",
                    "secret": "whsec_" + _b64(bytes(range(24))),
                }
            )
            payload = _post(client, token, "events/subscribe", params)
            error = payload["error"]
            assert error["code"] == -32026
            assert error["data"] == {"feature": "deliveryMode", "value": "push"}

    def test_a_malformed_callback_url_is_invalid_params(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            params = _subscribe_params(
                delivery={
                    "mode": "webhook",
                    "url": "http://insecure.example.com/h",
                    "secret": "whsec_" + _b64(bytes(range(24))),
                }
            )
            payload = _post(client, token, "events/subscribe", params)
            assert payload["error"]["code"] == -32602

    def test_a_malformed_secret_is_invalid_params(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            params = _subscribe_params(
                delivery={
                    "mode": "webhook",
                    "url": "https://r.example.com/h",
                    "secret": "not-a-whsec",
                }
            )
            payload = _post(client, token, "events/subscribe", params)
            assert payload["error"]["code"] == -32602

    @pytest.mark.parametrize(
        ("error", "expected_code", "expected_data"),
        [
            (
                EventNotInCatalogError("the requested event is not available"),
                -32023,
                {"kind": "event"},
            ),
            (
                SubscriptionKeyNotFoundError("no subscription matches this key"),
                -32023,
                {"kind": "subscription"},
            ),
            (SubscriptionForbiddenError("not permitted"), -32024, None),
            # The authorization guards' uniform absent/foreign-Subject
            # vocabulary is the events Forbidden outcome (no probing oracle).
            (NotFoundError("the requested workspace is not available"), -32024, None),
            (
                SubscriptionQuotaExceededError(
                    "limit", limit="subscriptions", max_subscriptions=128
                ),
                -32025,
                {"limit": "subscriptions", "max": 128},
            ),
            (
                CallbackEndpointVerificationError("failed", reason="challenge_failed"),
                -32027,
                {"reason": "challenge_failed"},
            ),
        ],
    )
    def test_the_service_vocabulary_projects_onto_the_pinned_codes(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        error: Exception,
        expected_code: int,
        expected_data: dict[str, Any] | None,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.subscribe_error = error
        with client:
            payload = _post(client, token, "events/subscribe", _subscribe_params())
            assert payload["error"]["code"] == expected_code
            if expected_data is None:
                assert "data" not in payload["error"]
            else:
                assert payload["error"]["data"] == expected_data

    def test_dependency_unavailability_is_never_a_revoked_authority(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        from openorc.services.errors import ExternalOperationUncertainError

        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.subscribe_error = ExternalOperationUncertainError(
            "the subscription grant authority is temporarily unavailable"
        )
        with client:
            payload = _post(client, token, "events/subscribe", _subscribe_params())
            assert payload["error"]["code"] == -32603
            assert "revoked" not in payload["error"]["message"]

    @pytest.mark.parametrize("malformed", ["60000", True])
    def test_a_malformed_ttl_wire_type_is_invalid_params_before_any_effect(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        malformed: Any,
    ) -> None:
        """The pinned wire type admits a JSON integer (or null) and nothing
        else: a numeric string or a boolean is rejected at the transport
        boundary — the subscription service is never invoked and no callback
        effect can occur."""
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "events/subscribe", _subscribe_params(ttlMs=malformed))
            assert payload["error"]["code"] == -32602
        assert recorded_subscribe.subscribe_calls == []

    def test_the_ttl_suggestion_reaches_the_service(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            _post(client, token, "events/subscribe", _subscribe_params(ttlMs=60_000))
            _post(client, token, "events/subscribe", _subscribe_params(ttlMs=None), request_id=3)
            _post(client, token, "events/subscribe", _subscribe_params(), request_id=4)
        suggestions = [call["ttl_suggestion_ms"] for call in recorded_subscribe.subscribe_calls]
        assert suggestions == [60_000, None, None]


class TestUnsubscribe:
    def test_a_valid_unsubscribe_returns_the_empty_standard_result(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(
                client,
                token,
                "events/unsubscribe",
                {
                    "name": "task_created",
                    "delivery": {"url": "https://receiver.example.com/hooks/mcp"},
                    "arguments": {"workspace_id": "11111111-1111-1111-1111-111111111111"},
                },
            )
            result = payload["result"]
            # The SDK's runner stamps its standard serverInfo _meta onto the
            # handler's result; the protocol fields are the empty Result's.
            assert result["resultType"] == "complete"
            assert set(result) - {"_meta"} == {"resultType"}

    def test_a_foreign_or_missing_key_is_the_uniform_not_found(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.unsubscribe_error = SubscriptionKeyNotFoundError(
            "no subscription matches this key"
        )
        with client:
            payload = _post(
                client,
                token,
                "events/unsubscribe",
                {
                    "name": "task_created",
                    "delivery": {"url": "https://receiver.example.com/hooks/mcp"},
                },
            )
            assert payload["error"]["code"] == -32023
            assert payload["error"]["data"] == {"kind": "subscription"}


class TestSubscriptionOutcomeDiagnostics:
    """The correlated subscription-outcome diagnostics (issue #614).

    One concise ordinary-log diagnostic per handled outcome of the two
    Events handlers: committed registration/renewal/removal successes
    reported only after the committed service completion, and every handled
    refusal with a fixed failure outcome, the method, and the existing MCP
    error code. Correlation is the trusted server-side request id the
    app-wide middleware attaches to every MCP request — verified against
    the response's ``x-openorc-request-id`` header. Never logged: callback
    URLs/hosts, secret/signature material, raw filters, or exception text.
    """

    def _post_with_correlation(
        self,
        client: TestClient,
        token: str,
        method: str,
        params: dict[str, Any],
    ) -> tuple[dict[str, Any], str]:
        response = client.post(
            "/mcp",
            json=_events_request(method, token, params),
            headers=_events_headers(token, method, name=params.get("name")),
        )
        return response.json(), response.headers["x-openorc-request-id"]

    def test_a_committed_registration_diagnoses_the_created_outcome(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        caplog.set_level(logging.INFO)
        with client:
            payload, request_id = self._post_with_correlation(
                client, token, "events/subscribe", _subscribe_params()
            )
            assert payload["result"]["resultType"] == "complete"
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.INFO
        assert records[0].getMessage() == (
            f"events/subscribe committed: outcome=created request_id={request_id}"
        )
        _assert_no_sensitive_material(records[0].getMessage())

    def test_a_committed_renewal_is_distinguished_from_a_registration(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.subscribe_renewed = True
        caplog.set_level(logging.INFO)
        with client:
            payload, request_id = self._post_with_correlation(
                client, token, "events/subscribe", _subscribe_params()
            )
            # The pinned wire result is unchanged by the renewal disclosure.
            assert payload["result"]["id"] == "01234567-89ab-cdef-0123-456789abcdef"
            assert payload["result"]["resultType"] == "complete"
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.INFO
        assert records[0].getMessage() == (
            f"events/subscribe committed: outcome=renewed request_id={request_id}"
        )
        _assert_no_sensitive_material(records[0].getMessage())

    def test_a_committed_removal_diagnoses_the_unsubscribe_outcome(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        caplog.set_level(logging.INFO)
        with client:
            payload, request_id = self._post_with_correlation(
                client,
                token,
                "events/unsubscribe",
                {
                    "name": "task_created",
                    "delivery": {"url": "https://receiver.example.com/hooks/mcp"},
                    "arguments": {"workspace_id": "11111111-1111-1111-1111-111111111111"},
                },
            )
            assert payload["result"]["resultType"] == "complete"
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.INFO
        assert records[0].getMessage() == (
            f"events/unsubscribe committed: outcome=removed request_id={request_id}"
        )
        _assert_no_sensitive_material(records[0].getMessage())

    @pytest.mark.parametrize(
        ("limit", "max_subscriptions", "expected_classification"),
        [
            ("challenge_attempts", None, " limit=challenge_attempts"),
            ("subscriptions", 128, " limit=subscriptions max=128"),
        ],
    )
    def test_a_typed_quota_refusal_classifies_the_limit(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
        limit: str,
        max_subscriptions: int | None,
        expected_classification: str,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.subscribe_error = SubscriptionQuotaExceededError(
            "limit", limit=limit, max_subscriptions=max_subscriptions
        )
        caplog.set_level(logging.WARNING)
        with client:
            payload, request_id = self._post_with_correlation(
                client, token, "events/subscribe", _subscribe_params()
            )
            assert payload["error"]["code"] == -32025
            assert payload["error"]["data"]["limit"] == limit
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        assert records[0].getMessage() == (
            f"events/subscribe refused: code=-32025 request_id={request_id}"
            f"{expected_classification}"
        )
        # The raw exception message is never interpolated into the log.
        _assert_no_sensitive_material(records[0].getMessage())

    def test_a_callback_verification_refusal_classifies_the_reason(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.subscribe_error = CallbackEndpointVerificationError(
            "failed", reason="challenge_failed"
        )
        caplog.set_level(logging.WARNING)
        with client:
            payload, request_id = self._post_with_correlation(
                client, token, "events/subscribe", _subscribe_params()
            )
            assert payload["error"]["code"] == -32027
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        assert records[0].getMessage() == (
            f"events/subscribe refused: code=-32027 request_id={request_id} reason=challenge_failed"
        )
        _assert_no_sensitive_material(records[0].getMessage())

    def test_a_handler_refused_unsubscribe_carries_no_service_classification(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.unsubscribe_error = SubscriptionKeyNotFoundError(
            "no subscription matches this key"
        )
        caplog.set_level(logging.WARNING)
        with client:
            payload, request_id = self._post_with_correlation(
                client,
                token,
                "events/unsubscribe",
                {
                    "name": "task_created",
                    "delivery": {"url": "https://receiver.example.com/hooks/mcp"},
                },
            )
            assert payload["error"]["code"] == -32023
            assert payload["error"]["data"] == {"kind": "subscription"}
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        assert records[0].getMessage() == (
            f"events/unsubscribe refused: code=-32023 request_id={request_id}"
        )
        _assert_no_sensitive_material(records[0].getMessage())

    @pytest.mark.parametrize(
        ("error", "expected_code"),
        [
            # The exception fields accept arbitrary strings; the diagnostic
            # allowlist is enforced, so an unexpected value emits no
            # classification at all (issue #614) while the wire projection
            # keeps its data unchanged.
            (
                SubscriptionQuotaExceededError("limit", limit="unexpected_limit"),
                -32025,
            ),
            (
                CallbackEndpointVerificationError("failed", reason="unexpected_reason"),
                -32027,
            ),
        ],
    )
    def test_an_unrecognized_classification_value_never_reaches_the_log(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
        error: Exception,
        expected_code: int,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        recorded_subscribe.subscribe_error = error
        caplog.set_level(logging.WARNING)
        with client:
            payload, request_id = self._post_with_correlation(
                client, token, "events/subscribe", _subscribe_params()
            )
            assert payload["error"]["code"] == expected_code
        records = _outcome_records(caplog)
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        assert records[0].getMessage() == (
            f"events/subscribe refused: code={expected_code} request_id={request_id}"
        )
        assert "unexpected_limit" not in records[0].getMessage()
        assert "unexpected_reason" not in records[0].getMessage()
        _assert_no_sensitive_material(records[0].getMessage())


class TestRoutingHeaders:
    def test_a_missing_name_header_is_the_pinned_header_mismatch(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "events/subscribe", _subscribe_params(), name=None)
            assert payload["error"]["code"] == -32020
        # A Beta-declaring client must send the named header: the service is
        # never invoked on the rejection.
        assert recorded_subscribe.subscribe_calls == []

    def test_a_mismatched_name_header_is_the_pinned_header_mismatch(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(
                client,
                token,
                "events/subscribe",
                _subscribe_params(),
                name="task_cancelled",
            )
            assert payload["error"]["code"] == -32020
        assert recorded_subscribe.subscribe_calls == []

    def test_a_malformed_encoded_name_header_is_the_pinned_header_mismatch(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        """A supplied but corrupt encoded header never matches by accident:
        `decode_header_value` maps the malformed sentinel to None, which can
        never equal the typed name — the pinned HeaderMismatch, with the
        service never invoked."""
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(
                client,
                token,
                "events/subscribe",
                _subscribe_params(),
                name="=?base64?!!!?=",
            )
            assert payload["error"]["code"] == -32020
        assert recorded_subscribe.subscribe_calls == []

    def test_the_matching_name_header_is_accepted(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "events/subscribe", _subscribe_params())
            assert "result" in payload

    def test_events_list_carries_no_name_header(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "events/list", {})
            assert payload["result"]["resultType"] == "complete"


def _assert_verified_principal(principal: Any, subject: UUID) -> None:
    """The fallback must serve the exact verified #525 admission identity."""
    assert principal.profile_id == subject
    assert str(principal.oauth_client_id) == CLIENT_ID
    assert principal.resource_scope == RESOURCE
    assert principal.issuer == PROJECT_URL + "/auth/v1"
    assert principal.admission_mode == "strict"


_COMPATIBILITY_DIAGNOSTIC = (
    "the events/subscribe request was admitted through the earlier-draft "
    "compatibility path: the optional mcp-name header was absent"
)


def _assert_single_compatibility_diagnostic(caplog: pytest.LogCaptureFixture) -> None:
    """One credential-safe diagnostic marks the fallback: method, path, and
    header absence only — no callback URL, secret or raw header material."""
    records = [
        record for record in caplog.records if record.name == "openorc.api.mcp.events.extension"
    ]
    assert len(records) == 1
    assert records[0].levelno == logging.INFO
    assert records[0].getMessage() == _COMPATIBILITY_DIAGNOSTIC


def _assert_no_compatibility_diagnostic(caplog: pytest.LogCaptureFixture) -> None:
    """Rejections never select the fallback, so no diagnostic fires."""
    assert not [
        record for record in caplog.records if record.name == "openorc.api.mcp.events.extension"
    ]


class TestEarlierDraftCompatibility:
    """The bounded earlier-draft compatibility path (issue #566).

    A client that never declares the Beta extension — the OpenAI earlier-
    draft wire convention — must reach the same subscription service through
    the same verified admission, on both the supplied-header rule and the
    genuinely absent-header fallback. Every rejection below is checked with
    a no-service-invocation assertion, and the fallback diagnostic is pinned
    to its credential-safe metadata.
    """

    def test_an_undeclared_matching_header_is_admitted_through_the_same_service(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        subject = uuid4()
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE, subject=subject)
        with client:
            payload = _post(
                client,
                token,
                "events/subscribe",
                _subscribe_params(),
                declared=False,
            )
            assert "result" in payload
        call = recorded_subscribe.subscribe_calls[0]
        assert call["event_name"] == "task_created"
        assert call["arguments"] == {"workspace_id": "11111111-1111-1111-1111-111111111111"}
        _assert_verified_principal(call["principal"], subject)
        # A supplied matching header is the pinned rule, not the fallback:
        # no compatibility diagnostic fires.
        _assert_no_compatibility_diagnostic(caplog)

    def test_an_undeclared_subscribe_with_an_absent_header_uses_the_fallback(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        subject = uuid4()
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE, subject=subject)
        caplog.set_level(logging.INFO)
        with client:
            payload = _post(
                client,
                token,
                "events/subscribe",
                _subscribe_params(),
                declared=False,
                name=None,
            )
            result = payload["result"]
            assert result["id"] == "01234567-89ab-cdef-0123-456789abcdef"
            assert result["resultType"] == "complete"
        call = recorded_subscribe.subscribe_calls[0]
        assert call["event_name"] == "task_created"
        assert call["arguments"] == {"workspace_id": "11111111-1111-1111-1111-111111111111"}
        _assert_verified_principal(call["principal"], subject)
        _assert_single_compatibility_diagnostic(caplog)

    def test_an_undeclared_unsubscribe_with_an_absent_header_uses_the_fallback(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        subject = uuid4()
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE, subject=subject)
        caplog.set_level(logging.INFO)
        with client:
            payload = _post(
                client,
                token,
                "events/unsubscribe",
                {
                    "name": "task_created",
                    "delivery": {"url": "https://receiver.example.com/hooks/mcp"},
                    "arguments": {"workspace_id": "11111111-1111-1111-1111-111111111111"},
                },
                declared=False,
                name=None,
            )
            assert payload["result"]["resultType"] == "complete"
        call = recorded_subscribe.unsubscribe_calls[0]
        assert call["event_name"] == "task_created"
        assert call["arguments"] == {"workspace_id": "11111111-1111-1111-1111-111111111111"}
        assert call["callback_url"] == "https://receiver.example.com/hooks/mcp"
        _assert_verified_principal(call["principal"], subject)
        # The unsubscribe fallback carries the unsubscribe method name.
        records = [
            record for record in caplog.records if record.name == "openorc.api.mcp.events.extension"
        ]
        assert len(records) == 1
        assert records[0].levelno == logging.INFO
        assert records[0].getMessage() == _COMPATIBILITY_DIAGNOSTIC.replace(
            "events/subscribe", "events/unsubscribe"
        )

    def test_an_undeclared_mismatching_header_is_rejected_without_the_fallback(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(
                client,
                token,
                "events/subscribe",
                _subscribe_params(),
                declared=False,
                name="task_cancelled",
            )
            assert payload["error"]["code"] == -32020
        assert recorded_subscribe.subscribe_calls == []
        _assert_no_compatibility_diagnostic(caplog)

    def test_an_undeclared_malformed_header_is_rejected_without_the_fallback(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(
                client,
                token,
                "events/subscribe",
                _subscribe_params(),
                declared=False,
                name="=?base64?!!!?=",
            )
            assert payload["error"]["code"] == -32020
        assert recorded_subscribe.subscribe_calls == []
        _assert_no_compatibility_diagnostic(caplog)

    def test_an_undeclared_empty_header_is_rejected_without_the_fallback(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(
                client,
                token,
                "events/subscribe",
                _subscribe_params(),
                declared=False,
                name="",
            )
            assert payload["error"]["code"] == -32020
        assert recorded_subscribe.subscribe_calls == []
        _assert_no_compatibility_diagnostic(caplog)


class TestOrdinaryCoexistence:
    def test_the_approved_tool_catalog_is_unchanged_beside_the_extension(
        self,
        settings_factory: Callable[..., Any],
        monkeypatch: pytest.MonkeyPatch,
        recorded_subscribe: RecordedSubscriptionService,
    ) -> None:
        client, key, _, _ = _mcp_client(settings_factory, monkeypatch)
        token = _client_token(key, aud=RESOURCE)
        with client:
            payload = _post(client, token, "tools/list", {})
            tools = payload["result"]["tools"]
            assert len(tools) == 45
            tool_names = {tool["name"] for tool in tools}
            assert not any(name.startswith("events/") for name in tool_names)
