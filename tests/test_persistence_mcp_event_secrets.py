"""Deterministic tests for the MCP webhook secret reference codec (issue #544).

The purpose-specific reference boundary is pure, so these tests prove the
v1 shape's total encoding, its strict canonical parse, its fail-closed
rejection of every foreign or malformed form (including the Connection
``auth_reference`` shape — purpose references are never cross-parseable),
and the description safety rule that no receiver URL or secret material
ever enters a Vault description.
"""

from __future__ import annotations

import uuid

import pytest

from openorc.persistence.mcp_event_secrets import (
    McpWebhookSecretReferenceError,
    create_webhook_signing_secret,
    encode_webhook_secret_reference,
    parse_webhook_secret_reference,
)

_SECRET_ID = uuid.uuid4()


def test_the_encoding_is_total_and_canonical() -> None:
    reference = encode_webhook_secret_reference(_SECRET_ID)
    assert reference == f"openorc:mcp-webhook-subscription:v1:vault:{_SECRET_ID}"
    assert parse_webhook_secret_reference(reference) == _SECRET_ID


def test_a_loose_uuid_rendering_is_malformed_not_accepted() -> None:
    loose = f"openorc:mcp-webhook-subscription:v1:vault:{str(_SECRET_ID).upper()}"
    with pytest.raises(McpWebhookSecretReferenceError):
        parse_webhook_secret_reference(loose)


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        f"openorc:connection-auth:v1:vault:{_SECRET_ID}",
        f"openorc:mcp-webhook-subscription:v2:vault:{_SECRET_ID}",
        "openorc:mcp-webhook-subscription:v1:vault:not-a-uuid",
        f"openorc:mcp-webhook-subscription:v1:vault:{_SECRET_ID}:extra",
        f"mcp:mcp-webhook-subscription:v1:vault:{_SECRET_ID}",
    ],
)
def test_foreign_and_malformed_references_fail_closed(value: object) -> None:
    with pytest.raises(McpWebhookSecretReferenceError):
        parse_webhook_secret_reference(value)  # type: ignore[arg-type]


def test_the_vault_description_carries_safe_identifiers_only() -> None:
    """The created description names the profile and subscription — never a
    callback URL (opaque receiver routing information is not a logging
    field) and never the secret value."""
    from openorc.persistence import mcp_event_secrets

    recorded: dict[str, object] = {}

    def fake_create(pool: object, *, secret: str, description: str) -> uuid.UUID:
        recorded["secret"] = secret
        recorded["description"] = description
        return uuid.uuid4()

    original = mcp_event_secrets.create_vault_secret
    mcp_event_secrets.create_vault_secret = fake_create
    try:
        create_webhook_signing_secret(
            None,  # type: ignore[arg-type]
            secret="whsec_material",
            subscription_id=uuid.uuid4(),
            profile_id=uuid.uuid4(),
        )
    finally:
        mcp_event_secrets.create_vault_secret = original
    assert recorded["secret"] == "whsec_material"
    description = str(recorded["description"])
    assert "receiver.example.com" not in description
    assert "whsec_material" not in description
    assert "subscription" in description and "profile" in description
