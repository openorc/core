"""MCP webhook signing and secret handling (issue #551).

Standard Webhooks signing for the one outbound signed-JSON POST boundary
(MCP Events, SEP-3415 Final, pinned snapshot
``537c03d0815f422ce2b347651185164d53abbd32``).

Contract:

- The client-supplied ``whsec_`` secret format is validated strictly: base64
  (with padding) decoding to 24–64 bytes. No generation, no system-wide
  secret, no deployment/user configuration and no Vault access live here.
- Raw signing material is kept only in the narrow redacted trusted holder
  (:class:`WebhookSigningSecret`): ``repr``/``str`` are redacted, the key
  bytes are reserved for the signing call, and no secret-bearing value is
  ever serialized, logged, used as an authorization header, or returned in
  evidence.
- Signatures follow the Standard Webhooks ``v1,`` scheme exactly: HMAC-
  SHA256 over ``webhook-id + "." + webhook-timestamp + "." + body`` with the
  base64-decoded secret bytes, base64-encoded behind the ``v1,`` prefix,
  over the exact serialized UTF-8 body bytes. The header is a
  **space-delimited** list: during bounded client-driven secret rotation the
  current and previous secrets each contribute one space-separated entry
  (``v1,<sigA> v1,<sigB>``), and a receiver accepting either entry verifies
  the delivery. Rotation lifecycle and previous-key expiry belong to #544.
- Each network attempt generates a fresh timestamp and signature; the
  caller supplies the safe stable message identifier (Standard Webhooks
  ``webhook-id`` charset only) and the MCP subscription identifier
  (``X-MCP-Subscription-Id``), both header-injection-safe by validation.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac

__all__ = [
    "WebhookHeaderMaterialError",
    "WebhookSigningSecret",
    "WebhookSigningSecretFormatError",
    "delivery_request_headers",
    "signature_entry",
    "verify_webhook_signature_entries",
    "webhook_signature_header",
]

_SECRET_PREFIX = "whsec_"
_SIGNATURE_PREFIX = "v1,"
_MIN_SECRET_BYTES = 24
_MAX_SECRET_BYTES = 64

# The Standard Webhooks webhook-id charset: high-entropy ASCII letters,
# digits, underscore and hyphen only (spec-mandated), which also makes the
# value header-injection-safe.
_MESSAGE_ID_CHARACTERS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-"
)


class WebhookSigningSecretFormatError(ValueError):
    """A supplied webhook signing secret is not a valid ``whsec_`` secret."""


class WebhookHeaderMaterialError(ValueError):
    """A supplied header identifier is absent in shape or not header-safe."""


def _validate_message_id(message_id: object) -> str:
    if not isinstance(message_id, str):
        raise WebhookHeaderMaterialError("the webhook message identifier must be a string")
    if not message_id or any(character not in _MESSAGE_ID_CHARACTERS for character in message_id):
        raise WebhookHeaderMaterialError(
            "the webhook message identifier must be non-empty ASCII letters,"
            " digits, underscores or hyphens"
        )
    return message_id


def _validate_subscription_id(subscription_id: object) -> str:
    if not isinstance(subscription_id, str):
        raise WebhookHeaderMaterialError("the MCP subscription identifier must be a string")
    if not subscription_id or any(
        not 0x21 <= ord(character) <= 0x7E for character in subscription_id
    ):
        raise WebhookHeaderMaterialError(
            "the MCP subscription identifier must be non-empty printable ASCII"
            " without whitespace or control characters"
        )
    return subscription_id


class WebhookSigningSecret:
    """Redacted holder of one client-supplied webhook signing secret.

    The secret is parsed strictly at construction and kept as raw key
    bytes, reserved for the signing call. ``repr``/``str`` are redacted so
    the secret has no representation path into logs, errors, evidence or
    telemetry.
    """

    __slots__ = ("_key",)

    def __init__(self, key: bytes) -> None:
        self._key = key

    def key(self) -> bytes:
        """Return the raw signing key bytes, reserved for the signing call."""
        return self._key

    def __repr__(self) -> str:
        return "WebhookSigningSecret(<redacted>)"

    def __str__(self) -> str:
        return repr(self)


def parse_webhook_signing_secret(value: object) -> WebhookSigningSecret:
    """Validate and hold one client-supplied ``whsec_`` signing secret.

    The value must be a string starting with ``whsec_`` whose remainder is
    base64 (padding required) decoding to 24–64 bytes under the pinned
    specification. The decoded bytes are never returned as a string and the
    holder's representations are redacted; errors are safe and never echo
    the supplied value.
    """
    if not isinstance(value, str):
        raise WebhookSigningSecretFormatError("a webhook signing secret must be a string")
    if not value.startswith(_SECRET_PREFIX) or len(value) <= len(_SECRET_PREFIX):
        raise WebhookSigningSecretFormatError(
            "a webhook signing secret must start with the whsec_ prefix and carry encoded material"
        )
    encoded = value[len(_SECRET_PREFIX) :]
    try:
        key = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        raise WebhookSigningSecretFormatError(
            "a webhook signing secret must carry well-formed base64 material"
        ) from None
    if not _MIN_SECRET_BYTES <= len(key) <= _MAX_SECRET_BYTES:
        raise WebhookSigningSecretFormatError(
            "a webhook signing secret must decode to 24 to 64 bytes"
        )
    return WebhookSigningSecret(key)


def signature_entry(
    secret: WebhookSigningSecret, message_id: str, timestamp: int, body: bytes
) -> str:
    """Compute one ``v1,<base64>`` Standard Webhooks signature entry.

    HMAC-SHA256 over ``webhook-id + "." + webhook-timestamp + "." + body``
    keyed with the decoded secret bytes, base64-encoded behind the ``v1,``
    prefix. ``body`` must be the exact serialized request body bytes.
    """
    _validate_message_id(message_id)
    _checked_timestamp(timestamp)
    if not isinstance(body, bytes):
        raise WebhookHeaderMaterialError("the signed body must be exact serialized bytes")
    signed_content = f"{message_id}.{timestamp}.".encode() + body
    digest = hmac.new(secret.key(), signed_content, hashlib.sha256).digest()
    return _SIGNATURE_PREFIX + base64.b64encode(digest).decode("ascii")


def webhook_signature_header(
    secrets: list[WebhookSigningSecret] | tuple[WebhookSigningSecret, ...],
    message_id: str,
    timestamp: int,
    body: bytes,
) -> str:
    """Build the ``webhook-signature`` header value for one attempt.

    One ``v1,<sig>`` entry per secret, **space-delimited** in the Standard
    Webhooks header grammar (``v1,<sigA> v1,<sigB>``): a receiver accepting
    any one entry verifies the delivery, which is the bounded client-driven
    rotation shape (#544 owns the rotation lifecycle). At least one secret
    is required.
    """
    if not isinstance(secrets, (list, tuple)) or not secrets or len(secrets) > 2:
        raise WebhookHeaderMaterialError(
            "signing requires exactly one secret, or two during rotation"
        )
    return " ".join(signature_entry(secret, message_id, timestamp, body) for secret in secrets)


def verify_webhook_signature_entries(
    header: str,
    configured_secret: object,
    message_id: str,
    timestamp: int,
    body: bytes,
) -> bool:
    """Receiver-side verification of one delivered ``webhook-signature`` header.

    Parses the space-delimited entries and accepts the delivery when any
    one entry matches the HMAC computed with the configured secret's key,
    exactly as Standard Webhooks receivers verify rotation headers.
    Requires a ``WebhookSigningSecret`` holder; raw strings are never
    accepted so the helper cannot be fed unvalidated secret material.
    """
    if not isinstance(configured_secret, WebhookSigningSecret):
        raise WebhookHeaderMaterialError(
            "verification requires a validated webhook signing secret holder"
        )
    _validate_message_id(message_id)
    _checked_timestamp(timestamp)
    if not isinstance(body, bytes):
        raise WebhookHeaderMaterialError("verification must run over exact body bytes")
    for entry in header.split(" "):
        if not entry.startswith(_SIGNATURE_PREFIX):
            continue
        presented = entry[len(_SIGNATURE_PREFIX) :]
        try:
            decoded = base64.b64decode(presented, validate=True)
        except (binascii.Error, ValueError):
            continue
        signed_content = f"{message_id}.{timestamp}.".encode() + body
        expected = hmac.new(configured_secret.key(), signed_content, hashlib.sha256).digest()
        if hmac.compare_digest(expected, decoded):
            return True
    return False


def delivery_request_headers(
    subscription_id: str,
    message_id: str,
    timestamp: int,
    body: bytes,
    secrets: list[WebhookSigningSecret] | tuple[WebhookSigningSecret, ...],
) -> dict[str, str]:
    """Build the complete signed delivery header set for one attempt.

    The Standard Webhooks headers (``webhook-id``, ``webhook-timestamp``,
    the space-delimited ``webhook-signature``) plus the MCP-specific
    ``X-MCP-Subscription-Id`` and the JSON content type. Identifiers are
    header-injection-safe by validation; no secret-bearing value appears in
    any header.
    """
    return {
        "content-type": "application/json",
        "webhook-id": _validate_message_id(message_id),
        "webhook-timestamp": str(_checked_timestamp(timestamp)),
        "webhook-signature": webhook_signature_header(secrets, message_id, timestamp, body),
        "x-mcp-subscription-id": _validate_subscription_id(subscription_id),
    }


def _checked_timestamp(timestamp: int) -> int:
    if not isinstance(timestamp, int) or isinstance(timestamp, bool) or timestamp < 0:
        raise WebhookHeaderMaterialError("the webhook timestamp must be a non-negative integer")
    return timestamp
