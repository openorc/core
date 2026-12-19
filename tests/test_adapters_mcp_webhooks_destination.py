"""Deterministic tests for the MCP webhook destination boundary (issue #551).

Covers the accepted destination shapes, the parameterized
unsafe/ambiguous rejections, verbatim preservation, the redacted
representations, and the address-literal delivery policy applied at parse
time.
"""

from __future__ import annotations

import pytest

from openorc.adapters.mcp_webhooks import (
    WebhookDestination,
    WebhookDestinationError,
    parse_webhook_destination_url,
)

PUBLIC_DESTINATION = "https://receiver.example.com:8443/callback?tag=x"


def test_a_permitted_https_destination_parses_with_verbatim_preservation() -> None:
    destination = parse_webhook_destination_url(PUBLIC_DESTINATION)

    assert isinstance(destination, WebhookDestination)
    assert destination.value() == PUBLIC_DESTINATION
    assert destination.hostname() == "receiver.example.com"
    assert destination.port() == 8443
    assert destination.request_path() == "/callback?tag=x"
    assert destination.literal_address() is None


def test_the_https_default_port_is_implied_without_an_explicit_port() -> None:
    destination = parse_webhook_destination_url("https://receiver.example.com/p")

    assert destination.port() == 443
    assert destination.request_path() == "/p"


def test_an_address_literal_destination_carries_its_parsed_public_address() -> None:
    destination = parse_webhook_destination_url("https://93.184.216.34/callback")

    assert destination.literal_address() is not None
    assert str(destination.literal_address()) == "93.184.216.34"


def test_the_destination_holder_never_represents_its_value() -> None:
    destination = parse_webhook_destination_url(PUBLIC_DESTINATION)

    assert "receiver.example.com" not in repr(destination)
    assert "receiver.example.com" not in str(destination)
    assert PUBLIC_DESTINATION not in repr(destination)


@pytest.mark.parametrize(
    "rejected",
    [
        "http://receiver.example.com/",
        "HTTP://receiver.example.com/x",  # handled below: uppercase https allowed
        "https://127.0.0.1/callback",
        "https://10.0.0.5/callback",
        "https://192.168.1.1/callback",
        "https://172.16.0.1/callback",
        "https://169.254.1.1/callback",
        "https://0.0.0.0/callback",
        "https://255.255.255.255/callback",
        "https://239.1.2.3/callback",
        "https://224.0.0.1/callback",
        "https://240.0.0.1/callback",
        "https://[::1]/callback",
        "https://[fe80::1]/callback",
        "https://[fc00::1]/callback",
        "https://[::ffff:10.0.0.5]/callback",
        "https://[::ffff:127.0.0.1]/callback",
        "https://[ff02::1]/callback",
        "https://[ff0e::1]/callback",
        "https://[fec0::1]/callback",
        "https://[2002:c0a8:101::1]/callback",
        "https://[2001:0:1234::1]/callback",
        "https://[2606:4700:4700::1111%eth0]/callback",
        "https://[fe80::1%en0]/callback",
        "https://user:secret@receiver.example.com/",
        "https://@receiver.example.com/",
        "https://receiver.example.com/path#fragment",
        "https://2130706433/",
        "https://0x7f000001/",
        "https://0177.0.0.1/",
        "https://127.1/",
        "https://1.2.3/",
        "https://10.1/",
        "https://0x7f.0.0.1/",
        "https://123.456.789.000/",
        "https://receiver.example.com./",
        "https://.receiver.example.com/",
        "https://localhost/",
        "https://loopback/",
        "https://exämple.com/",
        "https://bad<host>.example.com/",
        "https://receiver exämple.com/",
        "https://",
        "https://receiver.example.com:99999/",
        "https://receiver.example.com:notaport/",
        "receiver.example.com",
    ],
)
def test_unsafe_or_ambiguous_destinations_fail_closed(rejected: str) -> None:
    with pytest.raises(WebhookDestinationError):
        parse_webhook_destination_url(rejected)


def test_an_uppercase_https_scheme_is_still_https() -> None:
    destination = parse_webhook_destination_url("HTTPS://receiver.example.com/p")

    assert destination.hostname() == "receiver.example.com"


def test_non_string_destinations_fail_closed() -> None:
    with pytest.raises(WebhookDestinationError):
        parse_webhook_destination_url(None)  # type: ignore[arg-type]


def test_rejection_messages_never_echo_the_supplied_value() -> None:
    secret_shaped = "https://user:hunter2@receiver.example.com/"

    with pytest.raises(WebhookDestinationError) as exc_info:
        parse_webhook_destination_url(secret_shaped)

    message = str(exc_info.value)
    assert "hunter2" not in message
    assert "receiver.example.com" not in message
