"""Core-owned outbound MCP webhook security boundary (issue #551).

One SSRF-safe signed-JSON HTTPS POST path plus the signed endpoint
verification control envelope, shared by C5b (#544, subscription
lifecycle) and C6 (#529, asynchronous occurrence delivery). Network
mechanics only: no MCP method registration, no subscription state, no
delivery retry or scheduling policy, and no public endpoint.
"""

from .challenge import (
    CHALLENGE_REASON_DELIVERED,
    CHALLENGE_REASON_NONCE_MISMATCH,
    CHALLENGE_REASON_RESPONSE_INVALID,
    DEFAULT_NONCE_TTL_SECONDS,
    ChallengeOutcome,
    WebhookChallengeSender,
)
from .destination import (
    WebhookDestination,
    WebhookDestinationError,
    parse_webhook_destination_url,
)
from .limiter import (
    DEFAULT_WINDOW_ATTEMPTS,
    ChallengeAttemptLimiter,
    ChallengeAttemptLimitExceeded,
)
from .resolution import (
    BoundedHostResolver,
    WebhookDestinationAddressError,
    WebhookResolutionCapacityTimeout,
    WebhookResolutionError,
    WebhookResolutionTimeout,
    address_is_deliverable,
    deliverable_addresses,
)
from .signing import (
    WebhookHeaderMaterialError,
    WebhookSigningSecret,
    WebhookSigningSecretFormatError,
    delivery_request_headers,
    parse_webhook_signing_secret,
    signature_entry,
    verify_webhook_signature_entries,
    webhook_signature_header,
)
from .transport import (
    CATEGORY_CONNECTION_REFUSED,
    CATEGORY_DELIVERED,
    CATEGORY_DESTINATION_DENIED,
    CATEGORY_TIMEOUT,
    CATEGORY_TLS_ERROR,
    CATEGORY_TRANSPORT_FAILURE,
    DEFAULT_ATTEMPT_DEADLINE_SECONDS,
    MAX_OUTGOING_BODY_BYTES,
    MAX_RESPONSE_BODY_BYTES,
    OutboundWebhookClient,
    WebhookPostEvidence,
)

__all__ = [
    "CHALLENGE_REASON_DELIVERED",
    "CHALLENGE_REASON_NONCE_MISMATCH",
    "CHALLENGE_REASON_RESPONSE_INVALID",
    "CATEGORY_CONNECTION_REFUSED",
    "CATEGORY_DELIVERED",
    "CATEGORY_DESTINATION_DENIED",
    "CATEGORY_TIMEOUT",
    "CATEGORY_TLS_ERROR",
    "CATEGORY_TRANSPORT_FAILURE",
    "DEFAULT_ATTEMPT_DEADLINE_SECONDS",
    "DEFAULT_NONCE_TTL_SECONDS",
    "DEFAULT_WINDOW_ATTEMPTS",
    "MAX_OUTGOING_BODY_BYTES",
    "MAX_RESPONSE_BODY_BYTES",
    "BoundedHostResolver",
    "ChallengeAttemptLimiter",
    "ChallengeAttemptLimitExceeded",
    "ChallengeOutcome",
    "OutboundWebhookClient",
    "WebhookChallengeSender",
    "WebhookDestination",
    "WebhookDestinationAddressError",
    "WebhookDestinationError",
    "WebhookHeaderMaterialError",
    "WebhookPostEvidence",
    "WebhookResolutionCapacityTimeout",
    "WebhookResolutionError",
    "WebhookResolutionTimeout",
    "WebhookSigningSecret",
    "WebhookSigningSecretFormatError",
    "address_is_deliverable",
    "delivery_request_headers",
    "deliverable_addresses",
    "parse_webhook_destination_url",
    "parse_webhook_signing_secret",
    "signature_entry",
    "verify_webhook_signature_entries",
    "webhook_signature_header",
]
