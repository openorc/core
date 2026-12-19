"""Signed MCP webhook endpoint verification challenge (issue #551).

The pinned MCP Events control envelope for endpoint verification
(SEP-3415 Final, snapshot ``537c03d0815f422ce2b347651185164d53abbd32``):
a signed ``{"type":"verification","challenge":"<nonce>"}`` POST over the
**same** outbound boundary as every later delivery envelope. The receiver
echoes the challenge in a 2xx JSON body to prove intent; delivery may be
activated only on a constant-time match. This primitive neither creates
nor activates a subscription — #544 owns authorization, per-principal/
destination verification reuse, persistence and activation/rotation.

Contract:

- The challenge nonce is fresh cryptographically random material, single-
  use by construction (generated, sent, compared, discarded — never
  replayed) and short-lived: a match is honored only within the nonce's
  time-to-live from issuance.
- The envelope is signed with the same Standard Webhooks header set as a
  delivery, with a fresh timestamp/signature per attempt and a control
  ``webhook-id`` of the ``msg_<type>_<random>`` form; the caller supplies
  the derived subscription identifier and the validated client secret(s).
- The response must be a 2xx JSON object carrying the matching challenge
  within the bounded read deadline, compared in constant time. Wrong,
  missing, oversized, non-JSON, non-2xx and deadline-bound responses are
  safe classified failures — no retries, no redirects, no implicit
  success.
- The outcome is classified evidence only: fixed safe reasons plus the
  received status; the nonce, response bytes, headers and destination URL
  are never part of any representation or error text.
"""

from __future__ import annotations

import hmac
import json
import time
from secrets import token_hex, token_urlsafe
from typing import Any

from . import signing
from .destination import WebhookDestination
from .transport import CATEGORY_DELIVERED, OutboundWebhookClient, WebhookPostEvidence

__all__ = [
    "CHALLENGE_REASON_DELIVERED",
    "CHALLENGE_REASON_NONCE_MISMATCH",
    "CHALLENGE_REASON_RESPONSE_INVALID",
    "DEFAULT_NONCE_TTL_SECONDS",
    "ChallengeOutcome",
    "WebhookChallengeSender",
    "verify_challenge_response",
]

#: The nonce is honored only within this TTL from issuance.
DEFAULT_NONCE_TTL_SECONDS = 300.0

CHALLENGE_REASON_DELIVERED = "challenge_delivered"
CHALLENGE_REASON_NONCE_MISMATCH = "challenge_failed"
CHALLENGE_REASON_RESPONSE_INVALID = "challenge_failed"

_VERIFICATION_TYPE = "verification"
_NONCE_TOKEN_BYTES = 32
_MESSAGE_ID_PREFIX = "msg_verification_"


class ChallengeOutcome:
    """Classified safe evidence of one endpoint verification attempt.

    ``verified`` is true only for a 2xx JSON response carrying the matching
    nonce within the bounded deadline and the nonce TTL. ``reason`` is a
    fixed safe category (the transport category for pre-response failures,
    the pinned ``challenge_failed`` shape for a delivered-but-unverified
    response) and ``status`` carries the received HTTP status when one was
    received. No nonce, body, header or destination value is represented.
    """

    __slots__ = ("_reason", "_status", "_verified")

    def __init__(self, verified: bool, reason: str, status: int | None) -> None:
        self._verified = verified
        self._reason = reason
        self._status = status

    def verified(self) -> bool:
        """Return whether the endpoint proved intent to receive deliveries."""
        return self._verified

    def reason(self) -> str:
        """Return the fixed safe outcome category."""
        return self._reason

    def status(self) -> int | None:
        """Return the received HTTP status, when one was received."""
        return self._status

    def __repr__(self) -> str:
        return f"ChallengeOutcome(verified={self._verified!r}, reason={self._reason!r})"

    def __str__(self) -> str:
        return repr(self)


def verify_challenge_response(
    response_body: bytes,
    nonce: str,
    *,
    ttl_seconds: float,
    now: float,
    issued_at: float,
) -> str:
    """Classify one challenge response against the issued nonce.

    Returns an empty string when the response is a 2xx-shaped JSON object
    carrying exactly the matching nonce within the nonce TTL, and a fixed
    safe reason otherwise. The comparison is the standard library
    constant-time primitive over the nonce bytes.
    """
    if now - issued_at > ttl_seconds:
        return CHALLENGE_REASON_NONCE_MISMATCH
    try:
        parsed: Any = json.loads(response_body)
    except (ValueError, UnicodeDecodeError):
        return CHALLENGE_REASON_RESPONSE_INVALID
    if not isinstance(parsed, dict):
        return CHALLENGE_REASON_RESPONSE_INVALID
    challenge = parsed.get("challenge")
    if not isinstance(challenge, str):
        return CHALLENGE_REASON_RESPONSE_INVALID
    try:
        challenge_bytes = challenge.encode("utf-8")
    except UnicodeEncodeError:
        # A malformed challenge string (e.g. a lone surrogate) is a safe
        # classified failure, never an escaping encoding exception.
        return CHALLENGE_REASON_RESPONSE_INVALID
    if not hmac.compare_digest(nonce.encode("utf-8"), challenge_bytes):
        return CHALLENGE_REASON_NONCE_MISMATCH
    return ""


class WebhookChallengeSender:
    """The signed verification control-envelope sender.

    Composes the shared outbound client with the Standard Webhooks signing
    seam: every call generates a fresh single-use nonce and message
    identifier, a fresh timestamp and signature, and sends the verification
    envelope over the one SSRF-safe POST path. A call performs exactly one
    attempt; no retries, redirects or implicit success exist here.
    """

    def __init__(
        self,
        client: OutboundWebhookClient,
        secrets: list[signing.WebhookSigningSecret] | tuple[signing.WebhookSigningSecret, ...],
        subscription_id: str,
        *,
        nonce_ttl_seconds: float = DEFAULT_NONCE_TTL_SECONDS,
    ) -> None:
        if not 0 < nonce_ttl_seconds <= DEFAULT_NONCE_TTL_SECONDS:
            raise ValueError("the nonce TTL must be positive and within the pinned bound")
        self._client = client
        self._secrets = tuple(secrets)
        self._subscription_id = subscription_id
        self._nonce_ttl_seconds = nonce_ttl_seconds

    def send(self, destination: WebhookDestination) -> ChallengeOutcome:
        """Send one signed verification envelope and classify the outcome."""
        nonce = token_urlsafe(_NONCE_TOKEN_BYTES)
        issued_at = time.monotonic()
        message_id = f"{_MESSAGE_ID_PREFIX}{token_hex(8)}"
        body = json.dumps(
            {"type": _VERIFICATION_TYPE, "challenge": nonce}, separators=(",", ":")
        ).encode("utf-8")
        evidence: WebhookPostEvidence = self._client.post(
            destination,
            body,
            subscription_id=self._subscription_id,
            message_id=message_id,
            secrets=self._secrets,
            read_response_body=True,
        )
        if not evidence.delivered():
            if evidence.category() == CATEGORY_DELIVERED:
                # A received non-2xx status is a delivered-but-unverified
                # response: the pinned challenge_failed shape.
                return ChallengeOutcome(False, CHALLENGE_REASON_NONCE_MISMATCH, evidence.status())
            return ChallengeOutcome(False, evidence.category(), evidence.status())
        reason = verify_challenge_response(
            evidence.response_body_for_challenge_verification(),
            nonce,
            ttl_seconds=self._nonce_ttl_seconds,
            now=time.monotonic(),
            issued_at=issued_at,
        )
        if reason:
            return ChallengeOutcome(False, reason, evidence.status())
        return ChallengeOutcome(True, CHALLENGE_REASON_DELIVERED, evidence.status())
