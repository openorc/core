"""MCP-webhook-subscription-purpose secret boundary (issue #544).

The one focused persistence boundary for the signing secrets of MCP Events
webhook subscriptions. Client-supplied ``whsec_`` values are stored encrypted
in Supabase Vault through the shared exact-ID primitive
(:mod:`openorc.persistence.vault_exact_id`); subscription rows carry only the
opaque purpose-specific references this module encodes and parses — never
secret material.

Like the Connection-purpose boundary
(:mod:`openorc.persistence.runtime_control_secrets`), this module pairs the
opaque reference format with the purpose's operations over the shared
primitive. Purpose references are never cross-parseable: the v1 MCP-webhook
reference shape is distinct from the Connection ``auth_reference`` shape and
from any future purpose's shape, and only this boundary parses it.

The Vault description carries safe identifiers only (the subscription id and
Profile id) — never the callback URL, which may contain opaque receiver
routing information, and never the secret value.
"""

from __future__ import annotations

from uuid import UUID

from openorc.persistence.pool import DatabasePool
from openorc.persistence.vault_exact_id import (
    create_vault_secret,
    delete_vault_secret,
    read_vault_secret,
    vault_secret_exists,
)

__all__ = [
    "McpWebhookSecretReferenceError",
    "create_webhook_signing_secret",
    "delete_webhook_signing_secret",
    "encode_webhook_secret_reference",
    "parse_webhook_secret_reference",
    "read_webhook_signing_secret",
    "webhook_signing_secret_exists",
]

# The opaque v1 reference shape: five colon-separated segments with exact
# scheme, purpose, version, and backend tags, carrying one canonically
# rendered Vault secret UUID. The reference is a durable pointer to the
# secret's storage locator — never the secret value — and parsing it belongs
# to this secure credential boundary alone.
_REFERENCE_SEGMENTS = ("openorc", "mcp-webhook-subscription", "v1", "vault")


class McpWebhookSecretReferenceError(Exception):
    """A webhook secret reference is malformed or of an unrecognized format.

    Raised fail-closed by :func:`parse_webhook_secret_reference` for any value
    that is not a string, not exactly the v1 shape, or whose payload is not a
    canonically rendered UUID. The exception carries no secret material and no
    receiver URL — only the reference boundary's own safe description of the
    failure.
    """


def encode_webhook_secret_reference(secret_id: UUID) -> str:
    """Return the opaque v1 reference pointing at one Vault secret UUID.

    The encoding is total over valid UUIDs and always renders the canonical
    lowercase hyphenated form, so every reference this boundary writes is
    exactly what :func:`parse_webhook_secret_reference` accepts.
    """
    return ":".join((*_REFERENCE_SEGMENTS, str(secret_id)))


def parse_webhook_secret_reference(value: str) -> UUID:
    """Parse one opaque v1 reference to its Vault secret UUID.

    Fail closed: a non-string value, an unrecognized format, an unknown
    version or backend tag, or a payload that is not the canonical UUID
    rendering raises :class:`McpWebhookSecretReferenceError`. Only references
    this boundary's own encoder produces resolve; loose UUID forms are treated
    as malformed rather than opportunistically accepted.
    """
    if not isinstance(value, str):
        raise McpWebhookSecretReferenceError("a webhook secret reference must be a string")
    segments = value.split(":")
    if len(segments) != len(_REFERENCE_SEGMENTS) + 1 or tuple(segments[:-1]) != _REFERENCE_SEGMENTS:
        raise McpWebhookSecretReferenceError(
            "the webhook secret reference format is not recognized"
        )
    payload = segments[-1]
    try:
        secret_id = UUID(payload)
    except ValueError as exc:
        raise McpWebhookSecretReferenceError(
            "the webhook secret reference payload is not a valid secret identifier"
        ) from exc
    if str(secret_id) != payload:
        raise McpWebhookSecretReferenceError(
            "the webhook secret reference payload is not a canonical secret identifier"
        )
    return secret_id


def create_webhook_signing_secret(
    pool: DatabasePool, *, secret: str, subscription_id: UUID, profile_id: UUID
) -> UUID:
    """Store one encrypted Vault signing secret; return its UUID.

    The caller is the subscription service inside one composed transaction, so
    the returned UUID can be installed as the subscription row's opaque
    reference atomically (a failure there rolls the secret back with
    everything else). The description carries safe identifiers only.
    """
    return create_vault_secret(
        pool,
        secret=secret,
        description=(
            "openorc mcp webhook subscription signing secret "
            f"(profile {profile_id}, subscription {subscription_id})"
        ),
    )


def read_webhook_signing_secret(pool: DatabasePool, *, secret_id: UUID) -> str | None:
    """Return the decrypted secret value, or None when the UUID is unknown.

    Resolution is explicit and the decryption is owned by the shared
    primitive. The returned string is the signing material itself: callers
    must wrap it in the redacted secret-bearing boundary immediately and must
    never copy it into ordinary structures, DTOs, logs, or deliveries.
    """
    return read_vault_secret(pool, secret_id=secret_id)


def webhook_signing_secret_exists(pool: DatabasePool, *, secret_id: UUID) -> bool:
    """Report whether one exact Vault secret UUID exists — without decrypting."""
    return vault_secret_exists(pool, secret_id=secret_id)


def delete_webhook_signing_secret(pool: DatabasePool, *, secret_id: UUID) -> bool:
    """Delete one secret by exact UUID; return whether a row was removed.

    Used by rotation pruning, unsubscribe, and the aggregate-deletion
    lifecycle cleanup. Only this purpose's own referenced secrets are ever
    addressed; unrelated-purpose secrets are never touched.
    """
    return delete_vault_secret(pool, secret_id=secret_id)
