"""Deterministic tests for the signed MCP verification challenge (issue #551).

Covers the end-to-end signed challenge over the local TLS fixture, the
wrong/missing/non-JSON/non-2xx/oversized refusal matrix, the pure
response-classification contract (including the nonce TTL), the constant-
time comparison binding, and nonce freshness across attempts.
"""

from __future__ import annotations

import base64
import pathlib
from collections.abc import Iterator

import pytest

from openorc.adapters import mcp_webhooks as webhooks
from openorc.adapters.mcp_webhooks import (
    OutboundWebhookClient,
    WebhookChallengeSender,
    parse_webhook_destination_url,
    parse_webhook_signing_secret,
    resolution,
)
from openorc.adapters.mcp_webhooks.challenge import verify_challenge_response
from tests.fakes.mcp_webhook_receiver import McpWebhookReceiver, fixed_response

RECEIVER_HOSTNAME = "webhook-receiver.test"
SUBSCRIPTION_ID = "sub_abc123"


class _LoopbackResolver:
    def resolve(self, host: str, budget_seconds: float) -> list[str]:
        return ["127.0.0.1"]


@pytest.fixture
def receiver() -> Iterator[McpWebhookReceiver]:
    server = McpWebhookReceiver()
    yield server
    server.stop()


@pytest.fixture
def loopback_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test-scoped delivery-policy relaxation for the loopback fixture only."""
    import ipaddress

    real = resolution.deliverable_addresses
    real_deliverable = resolution.address_is_deliverable

    def permit_loopback(
        answers: list[str],
    ) -> list[ipaddress.IPv4Address | ipaddress.IPv6Address]:
        if set(answers) == {"127.0.0.1"}:
            return [ipaddress.ip_address("127.0.0.1")]
        return real(answers)

    def permit_loopback_literal(address: object) -> bool:
        if str(address) == "127.0.0.1":
            return True
        return real_deliverable(address)  # type: ignore[arg-type]

    monkeypatch.setattr(resolution, "deliverable_addresses", permit_loopback)
    monkeypatch.setattr(resolution, "address_is_deliverable", permit_loopback_literal)


def _sender(
    receiver: McpWebhookReceiver, monkeypatch: pytest.MonkeyPatch
) -> WebhookChallengeSender:

    client = OutboundWebhookClient(resolver=_LoopbackResolver())
    context = __import__("ssl").create_default_context()
    context.load_verify_locations(cadata=receiver.certificate_pem().decode("ascii"))
    monkeypatch.setattr(client, "_tls_context", context)
    secret = parse_webhook_signing_secret("whsec_" + base64.b64encode(b"k" * 32).decode())
    return WebhookChallengeSender(client, (secret,), SUBSCRIPTION_ID)


def _destination(receiver: McpWebhookReceiver):
    return parse_webhook_destination_url(receiver.url())


def test_a_matching_challenge_verifies(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.fakes.mcp_webhook_receiver import echo_challenge

    receiver.set_behavior(echo_challenge)
    sender = _sender(receiver, monkeypatch)

    outcome = sender.send(_destination(receiver))

    assert outcome.verified()
    assert outcome.reason() == "challenge_delivered"
    assert outcome.status() == 200
    delivered = receiver.requests()[0]
    body = __import__("json").loads(delivered.body)
    assert body["type"] == "verification"
    assert body["challenge"]
    assert delivered.headers["webhook-id"].startswith("msg_verification_")
    assert delivered.headers["x-mcp-subscription-id"] == SUBSCRIPTION_ID


def test_each_attempt_sends_a_fresh_nonce_and_verifies_independently(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.fakes.mcp_webhook_receiver import echo_challenge

    receiver.set_behavior(echo_challenge)
    sender = _sender(receiver, monkeypatch)

    # Each attempt generates its own fresh single-use nonce and a fresh
    # timestamp/signature; both envelope bodies differ, and each verifies.
    first = sender.send(_destination(receiver))
    second = sender.send(_destination(receiver))
    challenge_bodies = [request.body for request in receiver.requests()]

    assert first.verified()
    assert second.verified()
    assert second.status() == 200
    assert challenge_bodies[0] != challenge_bodies[1]


@pytest.mark.parametrize(
    ("status", "body"),
    [
        (200, b'{"type":"verification","challenge":"stale-value"}'),
        (200, b'{"type":"verification"}'),
        (200, b'{"type":"gap","cursor":"x"}'),
        (200, b'"just-a-string"'),
        (200, b"not-json"),
        (500, b'{"type":"verification"}'),
        (403, b"{}"),
    ],
)
def test_invalid_or_non_2xx_challenge_responses_are_refused(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    body: bytes,
) -> None:
    receiver.set_behavior(fixed_response(status, body))
    sender = _sender(receiver, monkeypatch)

    outcome = sender.send(_destination(receiver))

    assert not outcome.verified()
    assert outcome.reason() == "challenge_failed"
    assert outcome.status() == status


def test_an_oversized_challenge_response_is_refused(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    oversized = b"x" * (webhooks.MAX_RESPONSE_BODY_BYTES + 4096)
    receiver.set_behavior(fixed_response(200, oversized))
    sender = _sender(receiver, monkeypatch)

    outcome = sender.send(_destination(receiver))

    assert not outcome.verified()
    assert outcome.status() == 200


def test_verify_challenge_response_classifies_the_pure_contract() -> None:
    nonce = "nonce-value"
    matching = b'{"type":"verification","challenge":"nonce-value"}'

    assert (
        verify_challenge_response(matching, nonce, ttl_seconds=300.0, now=0.0, issued_at=0.0) == ""
    )
    # Expired nonce: a match beyond the TTL is not honored.
    assert (
        verify_challenge_response(matching, nonce, ttl_seconds=300.0, now=301.0, issued_at=0.0)
        == "challenge_failed"
    )
    # Wrong, missing or non-string challenge values.
    assert (
        verify_challenge_response(
            b'{"type":"verification","challenge":"other"}',
            nonce,
            ttl_seconds=300.0,
            now=0.0,
            issued_at=0.0,
        )
        == "challenge_failed"
    )
    assert (
        verify_challenge_response(
            b'{"type":"verification"}',
            nonce,
            ttl_seconds=300.0,
            now=0.0,
            issued_at=0.0,
        )
        == "challenge_failed"
    )
    assert (
        verify_challenge_response(
            b'{"type":"verification","challenge":null}',
            nonce,
            ttl_seconds=300.0,
            now=0.0,
            issued_at=0.0,
        )
        == "challenge_failed"
    )
    assert (
        verify_challenge_response(b"not-json", nonce, ttl_seconds=300.0, now=0.0, issued_at=0.0)
        == "challenge_failed"
    )
    assert (
        verify_challenge_response(b"[1,2,3]", nonce, ttl_seconds=300.0, now=0.0, issued_at=0.0)
        == "challenge_failed"
    )


def test_the_challenge_comparison_is_constant_time_primitively_bound() -> None:
    import openorc.adapters.mcp_webhooks.challenge as challenge_module

    source = pathlib.Path(challenge_module.__file__).read_text(encoding="utf-8")
    assert "hmac.compare_digest" in source


def test_outcome_representations_never_carry_the_nonce_or_destination(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.fakes.mcp_webhook_receiver import echo_challenge

    receiver.set_behavior(echo_challenge)
    sender = _sender(receiver, monkeypatch)
    destination = _destination(receiver)

    outcome = sender.send(destination)

    represented = repr(outcome) + str(outcome)
    assert RECEIVER_HOSTNAME not in represented
    assert str(receiver.port) not in represented
    recorded = receiver.requests()
    if recorded:
        assert recorded[0].body.decode("utf-8") not in represented


def test_the_c5b_composition_bounds_challenges_through_the_limiter(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from openorc.adapters.mcp_webhooks import ChallengeAttemptLimiter
    from tests.fakes.mcp_webhook_receiver import echo_challenge

    receiver.set_behavior(echo_challenge)
    sender = _sender(receiver, monkeypatch)
    limiter = ChallengeAttemptLimiter(max_concurrency=1)
    destination = _destination(receiver)

    with limiter.attempt(destination.hostname()):
        outcome = sender.send(destination)

    assert outcome.verified()
