"""Real-boundary tests for the MCP webhook transport boundary (issue #551).

Coverage against a controlled local TLS fixture: the dialed IP is the
validated answer, the original hostname is preserved for TLS certificate
validation, redirects are never followed, unsafe or ambiguous resolutions
deny the attempt pre-network, and stalled or trickling peers stay inside
the end-to-end attempt budget.
"""

from __future__ import annotations

import base64
import socket
import ssl
import threading
import time
from collections.abc import Iterator
from typing import Any

import pytest

from openorc.adapters import mcp_webhooks as webhooks
from openorc.adapters.mcp_webhooks import (
    CATEGORY_CONNECTION_REFUSED,
    CATEGORY_DELIVERED,
    CATEGORY_DESTINATION_DENIED,
    CATEGORY_TIMEOUT,
    CATEGORY_TLS_ERROR,
    OutboundWebhookClient,
    parse_webhook_destination_url,
    resolution,
)
from openorc.adapters.mcp_webhooks.transport import _dial, _parse_retry_after
from tests.fakes.mcp_webhook_receiver import (
    Behavior,
    McpWebhookReceiver,
    fixed_response,
    stall,
    trickle,
    trickle_headers,
)

RECEIVER_HOSTNAME = "webhook-receiver.test"
SUBSCRIPTION_ID = "sub_abc123"
BODY = b'{"type":"verification","challenge":"nonce"}'


class ScriptedResolver:
    """A fake per-call resolution seam with a recorded invocation count."""

    def __init__(self, answers: list[list[str]]) -> None:
        self._answers = answers
        self._calls = 0
        self.hosts: list[str] = []

    def resolve(self, host: str, budget_seconds: float) -> list[str]:
        self._calls += 1
        self.hosts.append(host)
        return self._answers[self._calls - 1]

    def calls(self) -> int:
        return self._calls


class DialRecorder:
    """Records every dialed (address, port) and delegates to the real dial."""

    def __init__(self) -> None:
        self.addresses: list[tuple[str, int]] = []

    def __call__(self, address: str, port: int, timeout: float) -> socket.socket:
        self.addresses.append((address, port))
        return _dial(address, port, timeout)


class _NoneResolver:
    """A resolver for literal-only tests (never consulted by the boundary)."""

    def resolve(self, host: str, budget_seconds: float) -> list[str]:
        raise AssertionError("a literal destination must not be resolved")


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


def _fixture_trusted_client(
    receiver: McpWebhookReceiver,
    monkeypatch: pytest.MonkeyPatch,
    *,
    resolver: object | None = None,
    deadline: float = 5.0,
) -> OutboundWebhookClient:

    client = OutboundWebhookClient(resolver=resolver, deadline_seconds=deadline)  # type: ignore[arg-type]
    context = ssl.create_default_context()
    context.load_verify_locations(cadata=receiver.certificate_pem().decode("ascii"))
    monkeypatch.setattr(client, "_tls_context", context)
    return client


def _post_secrets() -> tuple[webhooks.WebhookSigningSecret, ...]:
    return (webhooks.parse_webhook_signing_secret("whsec_" + base64.b64encode(b"k" * 32).decode()),)


def _post(
    client: OutboundWebhookClient, receiver: McpWebhookReceiver, body: bytes
) -> webhooks.WebhookPostEvidence:
    destination = parse_webhook_destination_url(receiver.url())
    return client.post(
        destination,
        body,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_abcdef1234",
        secrets=_post_secrets(),
    )


def test_a_signed_post_reaches_the_validated_ip_over_tls(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(fixed_response(200, b'{"ok":true}'))
    resolver = ScriptedResolver([["127.0.0.1"]])
    dial = DialRecorder()
    monkeypatch.setattr("openorc.adapters.mcp_webhooks.transport._dial", dial, raising=True)
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)
    body = b'{"type":"verification","challenge":"nonce"}'

    evidence = _post(client, receiver, body)

    assert evidence.category() == CATEGORY_DELIVERED
    assert evidence.status() == 200
    assert evidence.delivered()
    assert dial.addresses == [("127.0.0.1", receiver.port)]
    assert resolver.calls() == 1
    assert resolver.hosts == [RECEIVER_HOSTNAME]
    delivered = receiver.requests()[0]
    assert delivered.path == "/callback"
    assert delivered.headers["content-type"] == "application/json"
    assert delivered.headers["webhook-id"] == "msg_test_abcdef1234"
    assert delivered.headers["x-mcp-subscription-id"] == SUBSCRIPTION_ID
    assert delivered.body == body


def test_the_original_hostname_is_used_for_certificate_validation(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The TLS handshake only succeeds when the boundary presented the
    # fixture hostname as SNI and validated its certificate name.
    receiver.set_behavior(fixed_response(200, b"ok"))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)
    destination = parse_webhook_destination_url(receiver.url())

    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_sni01",
        secrets=_post_secrets(),
    )

    assert evidence.category() == CATEGORY_DELIVERED


def test_a_certificate_name_mismatch_fails_as_a_tls_error(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(fixed_response(200, b"ok"))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)
    destination = parse_webhook_destination_url(f"https://wrong-host.test:{receiver.port}/callback")

    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_bad01",
        secrets=_post_secrets(),
    )

    assert evidence.category() == CATEGORY_TLS_ERROR
    assert evidence.status() is None
    assert len(receiver.requests()) == 0


def test_a_redirect_status_is_classified_and_never_followed(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(fixed_response(302, b""))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)

    evidence = _post(client, receiver, BODY)

    assert evidence.category() == CATEGORY_DELIVERED
    assert evidence.status() == 302
    assert not evidence.delivered()
    assert resolver.calls() == 1
    assert len(receiver.requests()) == 1


@pytest.mark.parametrize(
    "answers",
    [
        ["10.0.0.5"],
        ["10.0.0.5", "10.0.0.6"],
        ["93.184.216.34", "10.0.0.5"],
        ["10.0.0.5", "93.184.216.34"],
        ["not-an-address"],
        [],
    ],
)
def test_unsafe_ambiguous_or_failed_answers_deny_the_attempt(
    receiver: McpWebhookReceiver,
    monkeypatch: pytest.MonkeyPatch,
    answers: list[str],
) -> None:
    dial = DialRecorder()
    monkeypatch.setattr("openorc.adapters.mcp_webhooks.transport._dial", dial, raising=True)
    resolver = ScriptedResolver([answers])
    client = OutboundWebhookClient(resolver=resolver)
    destination = parse_webhook_destination_url(receiver.url())

    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_deny1",
        secrets=_post_secrets(),
    )

    assert evidence.category() == CATEGORY_DESTINATION_DENIED
    assert evidence.status() is None
    assert dial.addresses == []
    assert evidence.delivered() is False


def test_private_resolution_after_a_public_answer_is_denied_per_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The dial seam records and refuses (no real network is touched); the
    # public answer still proves the public path dials its validated
    # address, and the next attempt's private re-resolution answer must be
    # denied pre-network (per-attempt rebinding safety).
    dialed: list[tuple[str, int]] = []

    def refusing_dial(address: str, port: int, timeout: float) -> socket.socket:
        dialed.append((address, port))
        raise ConnectionRefusedError()

    monkeypatch.setattr(
        "openorc.adapters.mcp_webhooks.transport._dial", refusing_dial, raising=True
    )

    class _RebindingResolver:
        def __init__(self) -> None:
            self._answers: list[list[str]] = [["93.184.216.34"], ["10.0.0.5"]]
            self._calls = 0

        def resolve(self, host: str, budget_seconds: float) -> list[str]:
            self._calls += 1
            return self._answers[self._calls - 1]

    destination = parse_webhook_destination_url("https://rebinding-target.test/callback")
    client = OutboundWebhookClient(resolver=_RebindingResolver())

    refused = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_rebind01",
        secrets=_post_secrets(),
    )
    denied = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_rebind01",
        secrets=_post_secrets(),
    )

    assert refused.category() == CATEGORY_CONNECTION_REFUSED
    assert denied.category() == CATEGORY_DESTINATION_DENIED
    assert dialed == [("93.184.216.34", 443)]


def test_a_refused_connection_is_classified(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
) -> None:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    closed_port = probe.getsockname()[1]
    probe.close()
    destination = parse_webhook_destination_url(f"https://127.0.0.1:{closed_port}/callback")
    client = OutboundWebhookClient(resolver=_NoneResolver(), deadline_seconds=2.0)

    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_ref01",
        secrets=_post_secrets(),
    )

    assert evidence.category() == CATEGORY_CONNECTION_REFUSED


def test_a_stalled_resolution_stays_inside_the_end_to_end_budget(
    receiver: McpWebhookReceiver,
) -> None:
    release = threading.Event()

    def stalled_getaddrinfo(
        host: str, port: int, family: int, type: int
    ) -> list[tuple[object, ...]]:
        # The resolution outlives the attempt budget; the bounded resolver
        # abandons it as a typed timeout at the deadline, without any
        # subsequent dial.
        release.wait(timeout=10.0)
        return []

    resolver = resolution.BoundedHostResolver(
        resolve_call=stalled_getaddrinfo,
        max_concurrent=1,  # type: ignore[arg-type]
    )
    client = OutboundWebhookClient(resolver=resolver, deadline_seconds=0.4)
    destination = parse_webhook_destination_url(receiver.url())

    started = time.monotonic()
    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_stall1",
        secrets=_post_secrets(),
    )
    elapsed = time.monotonic() - started
    release.set()
    resolver.shutdown()

    assert evidence.category() == CATEGORY_TIMEOUT
    assert evidence.status() is None
    assert 0.35 <= elapsed < 1.5


def test_a_stalled_peer_response_stays_inside_the_end_to_end_budget(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(stall(2.0))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver, deadline=0.6)
    destination = parse_webhook_destination_url(receiver.url())

    started = time.monotonic()
    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_stall2",
        secrets=_post_secrets(),
        read_response_body=True,
    )
    elapsed = time.monotonic() - started

    assert evidence.category() == CATEGORY_TIMEOUT
    assert 0.55 <= elapsed < 2.0


def test_a_continuously_trickling_response_stays_inside_the_budget(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(trickle(0.05))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver, deadline=0.8)
    destination = parse_webhook_destination_url(receiver.url())

    started = time.monotonic()
    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_trik1",
        secrets=_post_secrets(),
        read_response_body=True,
    )
    elapsed = time.monotonic() - started

    assert evidence.category() == CATEGORY_TIMEOUT
    assert 0.75 <= elapsed < 2.5


def test_an_oversized_response_is_a_bounded_transport_failure(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    oversized = webhooks.MAX_RESPONSE_BODY_BYTES + 4096
    receiver.set_behavior(fixed_response(200, b"y" * oversized))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)

    evidence = client.post(
        parse_webhook_destination_url(receiver.url()),
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_oversize1",
        secrets=_post_secrets(),
        read_response_body=True,
    )

    assert evidence.category() == webhooks.CATEGORY_TRANSPORT_FAILURE
    assert evidence.status() == 200
    assert not evidence.delivered()
    assert (
        len(evidence.response_body_for_challenge_verification()) <= webhooks.MAX_RESPONSE_BODY_BYTES
    )


@pytest.mark.parametrize(
    ("bad_body", "message"),
    [
        ("not-bytes", "exact serialized bytes"),
        (b"x" * (webhooks.MAX_OUTGOING_BODY_BYTES + 1), "outgoing cap"),
    ],
)
def test_invalid_outgoing_bodies_fail_closed_before_any_network_action(
    receiver: McpWebhookReceiver,
    bad_body: object,
    message: str,
) -> None:
    client = OutboundWebhookClient(resolver=_NoneResolver())
    destination = parse_webhook_destination_url(receiver.url())

    with pytest.raises(ValueError) as exc_info:
        client.post(
            destination,
            bad_body,  # type: ignore[arg-type]
            subscription_id=SUBSCRIPTION_ID,
            message_id="msg_test_body1",
            secrets=_post_secrets(),
        )

    assert message in str(exc_info.value)
    assert len(receiver.requests()) == 0


def test_resolution_admission_bounds_queued_and_active_work(
    receiver: McpWebhookReceiver,
) -> None:
    gate = threading.Event()
    invocations = []

    def gated_getaddrinfo(host: str, port: int, family: int, type: int) -> list[tuple[object, ...]]:
        invocations.append(host)
        gate.wait(timeout=5.0)
        return []

    bounded = resolution.BoundedHostResolver(
        resolve_call=gated_getaddrinfo,
        max_concurrent=1,
    )
    client = OutboundWebhookClient(resolver=bounded, deadline_seconds=0.5)
    second = OutboundWebhookClient(resolver=bounded, deadline_seconds=0.3)
    destination = parse_webhook_destination_url(receiver.url())
    holder = threading.Thread(
        target=lambda: client.post(
            destination,
            BODY,
            subscription_id=SUBSCRIPTION_ID,
            message_id="msg_test_adm101",
            secrets=_post_secrets(),
        ),
        daemon=True,
    )
    holder.start()
    time.sleep(0.15)

    # While the single slot is held, a second attempt is refused admission
    # (typed timeout) and must NOT submit additional resolution work.
    evidence = second.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_adm101",
        secrets=_post_secrets(),
    )
    gate.set()
    holder.join(timeout=5)
    bounded.shutdown()

    assert evidence.category() == CATEGORY_TIMEOUT
    assert len(invocations) == 1


def test_slow_response_headers_stay_inside_the_end_to_end_budget(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The peer completes the TCP/TLS exchange and then trickles the status
    # line and headers one byte at a time, indefinitely: each buffered
    # header read succeeds before the per-read socket timeout, so only the
    # absolute end-to-end deadline bound can interrupt the exchange.
    receiver.set_behavior(trickle_headers(0.05))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver, deadline=0.6)
    destination = parse_webhook_destination_url(receiver.url())

    started = time.monotonic()
    evidence = client.post(
        destination,
        BODY,
        subscription_id=SUBSCRIPTION_ID,
        message_id="msg_test_slowhdr1",
        secrets=_post_secrets(),
    )
    elapsed = time.monotonic() - started

    assert evidence.category() == CATEGORY_TIMEOUT
    assert 0.55 <= elapsed < 2.5


def test_the_host_header_is_derived_from_the_validated_destination(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(fixed_response(200, b"ok"))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)

    evidence = _post(client, receiver, BODY)

    assert evidence.category() == CATEGORY_DELIVERED
    delivered = receiver.requests()[0]
    assert delivered.headers["host"] == f"{RECEIVER_HOSTNAME}:{receiver.port}"


def test_the_boundary_accepts_no_caller_supplied_headers() -> None:
    # The post contract takes no header mapping: authorization, cookies,
    # Host overrides and arbitrary request headers cannot enter the shared
    # boundary structurally (#551). A caller attempting the old shape is a
    # programming error, not a security seam.
    client = OutboundWebhookClient(resolver=_NoneResolver())
    destination = parse_webhook_destination_url("https://receiver.example.com/callback")

    with pytest.raises(TypeError):
        client.post(  # type: ignore[misc]
            destination,
            BODY,
            {"authorization": "attacker"},  # type: ignore[arg-type]
        )


def test_ordinary_delivery_classifies_the_status_without_reading_the_body(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(fixed_response(200, b"arbitrary receiver response"))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)

    evidence = _post(client, receiver, BODY)

    assert evidence.category() == CATEGORY_DELIVERED
    assert evidence.status() == 200
    # The receiver body is not buffered for ordinary delivery; only the
    # in-package challenge seam reads it (read_response_body=True).
    assert evidence._response_body == b""


# --- C6 (issue #529): the bounded validated Retry-After extension ---------------


def _retry_after_behavior(status: int, header: str | None) -> Behavior:
    """Answer one fixed status with an optional Retry-After header."""

    def behavior(handler: Any, _request: Any) -> None:
        handler.send_response(status)
        if header is not None:
            handler.send_header("Retry-After", header)
        handler.send_header("Content-Length", "0")
        handler.end_headers()

    return behavior


def test_a_well_formed_retry_after_yields_the_bounded_typed_delay(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(_retry_after_behavior(503, "7"))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)

    evidence = _post(client, receiver, BODY)

    assert evidence.category() == CATEGORY_DELIVERED
    assert evidence.status() == 503
    assert not evidence.delivered()
    assert evidence.retry_after_delay() == 7.0
    # The raw header value never enters any representation.
    assert "7" not in repr(evidence)
    assert "7" not in str(evidence)


def test_a_retry_after_http_date_is_validated_relative_to_the_attempt(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime, timedelta
    from email.utils import format_datetime

    receiver.set_behavior(
        _retry_after_behavior(429, format_datetime(datetime.now(UTC) + timedelta(seconds=30)))
    )
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)

    evidence = _post(client, receiver, BODY)

    assert evidence.category() == CATEGORY_DELIVERED
    assert evidence.status() == 429
    delay = evidence.retry_after_delay()
    assert delay is not None
    assert 0 < delay <= 30 + 60  # bounded, never the raw date


def test_an_absent_retry_after_yields_no_guidance(
    receiver: McpWebhookReceiver,
    loopback_policy: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver.set_behavior(_retry_after_behavior(503, None))
    resolver = ScriptedResolver([["127.0.0.1"]])
    client = _fixture_trusted_client(receiver, monkeypatch, resolver=resolver)

    evidence = _post(client, receiver, BODY)

    assert evidence.category() == CATEGORY_DELIVERED
    assert evidence.status() == 503
    assert evidence.retry_after_delay() is None


class TestParseRetryAfterUnit:
    """The validator's own contract (delta-seconds, HTTP-date, rejections)."""

    def test_a_delta_value_is_honored(self) -> None:
        assert _parse_retry_after("120", 1000.0) == 120.0

    def test_a_future_http_date_yields_the_relative_delay(self) -> None:
        from datetime import UTC, datetime, timedelta
        from email.utils import format_datetime

        now = 1_000_000.0
        instant = datetime.fromtimestamp(now, tz=UTC) + timedelta(seconds=45)
        assert _parse_retry_after(format_datetime(instant), now) == pytest.approx(45.0)

    @pytest.mark.parametrize(
        "value",
        [None, "", "soon", "1.5.5", "-5", "0", "86400.1", "1e400", "NaN"],
    )
    def test_missing_malformed_negative_zero_and_over_bound_yield_none(
        self, value: str | None
    ) -> None:
        assert _parse_retry_after(value, 1000.0) is None

    def test_a_past_http_date_yields_none(self) -> None:
        from datetime import UTC, datetime, timedelta
        from email.utils import format_datetime

        now = 1_000_000.0
        instant = datetime.fromtimestamp(now, tz=UTC) - timedelta(seconds=45)
        assert _parse_retry_after(format_datetime(instant), now) is None

    def test_the_maximum_bound_is_honored_inclusively(self) -> None:
        assert _parse_retry_after("86400", 1000.0) == 86400.0
