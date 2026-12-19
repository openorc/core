"""Deterministic tests for the MCP webhook signing seam (issue #551).

Covers the strict ``whsec_`` secret parsing and redaction, the exact
Standard Webhooks HMAC vector over the raw body bytes, the fresh
timestamp/signature requirement, and the space-delimited dual-secret
rotation header where either secret independently validates the header.
"""

from __future__ import annotations

import base64
import hashlib
import hmac

import pytest

from openorc.adapters.mcp_webhooks import (
    WebhookHeaderMaterialError,
    WebhookSigningSecret,
    WebhookSigningSecretFormatError,
    delivery_request_headers,
    parse_webhook_signing_secret,
    signature_entry,
    webhook_signature_header,
)
from openorc.adapters.mcp_webhooks.signing import verify_webhook_signature_entries

MESSAGE_ID = "msg_verification_abcdef1234567890"
TIMESTAMP = 1_700_000_000
BODY = b'{"type":"verification","challenge":"nonce-value"}'


def _secret(raw: bytes) -> WebhookSigningSecret:
    return parse_webhook_signing_secret("whsec_" + base64.b64encode(raw).decode())


CURRENT = _secret(b"c" * 32)
PREVIOUS = _secret(b"p" * 32)


def _expected_signature(raw_key: bytes, timestamp: int, body: bytes) -> str:
    content = MESSAGE_ID.encode("utf-8") + f".{timestamp}.".encode() + body
    digest = hmac.new(raw_key, content, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode("ascii")


def _independent_verify(
    header: str, raw_key: bytes, message_id: str, timestamp: int, body: bytes
) -> bool:
    """Receiver-side verification through the module's Standard Webhooks helper."""
    return verify_webhook_signature_entries(header, _secret(raw_key), message_id, timestamp, body)


def test_known_hmac_vector_matches_independent_computation() -> None:
    header = webhook_signature_header((CURRENT,), MESSAGE_ID, TIMESTAMP, BODY)

    assert header == _expected_signature(b"c" * 32, TIMESTAMP, BODY)


def test_the_signature_is_computed_over_the_exact_body_bytes() -> None:
    altered = BODY[:-1] + b"X}"

    assert webhook_signature_header((CURRENT,), MESSAGE_ID, TIMESTAMP, BODY) != (
        webhook_signature_header((CURRENT,), MESSAGE_ID, TIMESTAMP, altered)
    )


def test_the_rotation_header_is_space_delimited() -> None:
    header = webhook_signature_header((CURRENT, PREVIOUS), MESSAGE_ID, TIMESTAMP, BODY)

    entries = header.split(" ")
    assert len(entries) == 2
    assert entries[0] == _expected_signature(b"c" * 32, TIMESTAMP, BODY)
    assert entries[1] == _expected_signature(b"p" * 32, TIMESTAMP, BODY)
    assert all(entry.startswith("v1,") for entry in entries)


def test_either_secret_independently_validates_the_rotation_header() -> None:
    header = webhook_signature_header((CURRENT, PREVIOUS), MESSAGE_ID, TIMESTAMP, BODY)
    entries = header.split(" ")
    assert len(entries) == 2

    # A receiver-side loop: each space-delimited entry is verified against
    # its own secret until one matches, exactly as Standard Webhooks
    # receivers verify rotation headers.
    for raw in (b"c" * 32, b"p" * 32):
        assert _independent_verify(header, raw, MESSAGE_ID, TIMESTAMP, BODY)
    assert all(entry.startswith("v1,") for entry in entries)


def test_an_unrelated_secret_never_validates_the_rotation_header() -> None:
    header = webhook_signature_header((CURRENT, PREVIOUS), MESSAGE_ID, TIMESTAMP, BODY)

    assert not _independent_verify(header, b"x" * 32, MESSAGE_ID, TIMESTAMP, BODY)


def test_a_retry_regenerates_the_timestamp_and_signature() -> None:
    first = webhook_signature_header((CURRENT,), MESSAGE_ID, TIMESTAMP, BODY)
    second = webhook_signature_header((CURRENT,), MESSAGE_ID, TIMESTAMP + 1, BODY)

    assert first != second
    assert second == _expected_signature(b"c" * 32, TIMESTAMP + 1, BODY)


def test_delivery_request_headers_carry_the_full_signed_set() -> None:
    headers = delivery_request_headers("sub_abc123", MESSAGE_ID, TIMESTAMP, BODY, (CURRENT,))

    assert headers["content-type"] == "application/json"
    assert headers["webhook-id"] == MESSAGE_ID
    assert headers["webhook-timestamp"] == str(TIMESTAMP)
    assert headers["webhook-signature"] == _expected_signature(b"c" * 32, TIMESTAMP, BODY)
    assert headers["x-mcp-subscription-id"] == "sub_abc123"


@pytest.mark.parametrize(
    "malformed",
    [
        "whsec_",
        "secretvalue",
        "whsec_" + base64.b64encode(b"short").decode(),
        "whsec_" + base64.b64encode(b"2" * 23).decode(),
        "whsec_" + base64.b64encode(b"9" * 65).decode(),
        "whsec_" + base64.b64encode(b"8" * 32).decode()[:-2],
        "whsec_not-base64!!",
        "whsec_" + base64.b64encode(b"z" * 32).decode() + " ",
    ],
)
def test_malformed_secrets_fail_closed(malformed: str) -> None:
    with pytest.raises(WebhookSigningSecretFormatError):
        parse_webhook_signing_secret(malformed)


def test_non_string_secrets_fail_closed() -> None:
    with pytest.raises(WebhookSigningSecretFormatError):
        parse_webhook_signing_secret(None)  # type: ignore[arg-type]


def test_the_secret_holder_never_represents_its_value() -> None:
    raw = b"s" * 32
    secret = _secret(raw)

    assert secret.key() == raw
    assert base64.b64encode(raw).decode() not in repr(secret)
    assert base64.b64encode(raw).decode() not in str(secret)
    assert repr(secret) == "WebhookSigningSecret(<redacted>)"


def test_format_error_messages_never_echo_the_supplied_secret() -> None:
    supplied = "whsec_not-valid-material!!"

    with pytest.raises(WebhookSigningSecretFormatError) as exc_info:
        parse_webhook_signing_secret(supplied)

    assert supplied not in str(exc_info.value)


@pytest.mark.parametrize(
    "bad_id",
    ["", "with space", "with.dot", "with/slash", "id\ninjected", None, 42],
)
def test_invalid_message_identifiers_fail_closed(bad_id: object) -> None:
    with pytest.raises(WebhookHeaderMaterialError):
        signature_entry(CURRENT, bad_id, TIMESTAMP, BODY)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "bad_subscription",
    ["", "sub with space", "sub\ninjected", "sub\ttab", None, 42],
)
def test_invalid_subscription_identifiers_fail_closed(bad_subscription: object) -> None:
    with pytest.raises(WebhookHeaderMaterialError):
        delivery_request_headers(
            bad_subscription,  # type: ignore[arg-type]
            MESSAGE_ID,
            TIMESTAMP,
            BODY,
            (CURRENT,),
        )


def test_no_secret_or_signature_material_appears_in_header_material_errors() -> None:
    with pytest.raises(WebhookHeaderMaterialError) as exc_info:
        webhook_signature_header((), MESSAGE_ID, TIMESTAMP, BODY)

    assert BODY.decode() not in str(exc_info.value)
    assert MESSAGE_ID not in str(exc_info.value)
