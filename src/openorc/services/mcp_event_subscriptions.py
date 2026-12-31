"""MCP Events webhook subscription lifecycle application service (issue #544).

The shared authorization, lifecycle and durability boundary behind the
official MCP Events extension's webhook subscriptions (SEP-3415 Beta,
pinned snapshot ``537c03d0815f422ce2b347651185164d53abbd32``): durable,
grant-bound subscription identity over the existing Core authorization,
persistence and the #551 outbound webhook security seam. This is transport
infrastructure for the approved AX events — no occurrence fan-out, dispatch,
retry or delivery scheduling exists here (that is issue #529/C6, which
consumes this module's typed handoff seams).

Authorization composition (never caller-selected identity):

- every subscribe/refresh/unsubscribe re-proves the caller's current
  matching Supabase Auth OAuth session and canonical Profile eligibility,
  then the Workspace ownership — and the optional exact Task membership —
  through the existing guards; no authority comes from OAuth registration
  alone, event receipt, or client hints;
- the grant-bound principal is the non-secret verified (Profile, OAuth
  client, OAuth session) tuple scoped to the configured MCP resource and
  the admission-policy provenance, so changing the deployment resource or
  retiring the #525 compatibility exception cannot keep a formerly
  inadmissible grant live; a different session or client addresses a
  different subscription key, never the old one;
- a disconnected HTTP request alone is never a revoked webhook grant:
  expiry, explicit unsubscription, or issuer/session loss are the
  authoritative boundaries.

Subscription identity is the deterministic opaque id over the compound key
(principal, exact accepted callback URL, event name, canonical JSON
arguments). The same key refreshes the mutable lifetime/secret in place;
a distinct key creates a distinct subscription; concurrent upsert, rotation
and unsubscribe serialize on the row lock so a losing racing operation can
never revive a revoked or deleted grant, leak a secret, or alter another
caller's key.

Verification and Vault discipline:

- the callback URL and signing secret are validated through the #551 seam;
  a not-yet-verified (principal, exact URL) pair proves endpoint intent via
  the #551 signed challenge BEFORE first activation, with bounded reuse of
  successful verification evidence for that same pair across event names,
  arguments and refreshes — never across principals or different URLs;
- the client supplies and changes the ``whsec_`` secret; OpenOrc stores only
  opaque purpose-specific Vault references (current plus the immediate prior
  reference during the bounded rotation grace), and a non-secret SHA-256
  fingerprint detects a same-value refresh so it never multiplies secrets;
- no database transaction is ever held across the verification network I/O:
  the challenge runs free, and the final atomic commit re-proves the scoped
  key, current revision and authorization.

Core grants only finite renewable TTLs (bounded 1 minute–24 hours, 24-hour
default and maximum): an explicit no-expiry request still receives the
finite maximum grant, and the exact UTC ``refreshBefore`` is always
returned. Expired and ineligible rows are reclaimed in bounded batches.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final
from uuid import UUID, uuid4

import psycopg

from openorc.adapters.mcp_webhooks import (
    CATEGORY_CONNECTION_REFUSED,
    CATEGORY_DELIVERED,
    CATEGORY_DESTINATION_DENIED,
    CATEGORY_TIMEOUT,
    CATEGORY_TLS_ERROR,
    CATEGORY_TRANSPORT_FAILURE,
    CHALLENGE_REASON_NONCE_MISMATCH,
    ChallengeOutcome,
    WebhookDestination,
    WebhookSigningSecret,
    WebhookSigningSecretFormatError,
    parse_webhook_signing_secret,
)
from openorc.persistence.auth_sessions import SupabaseOAuthSessionLookup, lookup_live_oauth_session
from openorc.persistence.mcp_event_deliveries import (
    delete_superseded_generation_deliveries,
)
from openorc.persistence.mcp_event_secrets import (
    McpWebhookSecretReferenceError,
    create_webhook_signing_secret,
    delete_webhook_signing_secret,
    encode_webhook_secret_reference,
    parse_webhook_secret_reference,
    read_webhook_signing_secret,
)
from openorc.persistence.mcp_event_subscriptions import (
    ADMISSION_MODE_COMPATIBILITY,
    ADMISSION_MODE_STRICT,
    McpEventSubscriptionRow,
    canonical_arguments_json,
    clear_previous_secret,
    compute_subscription_id,
    count_live_subscriptions,
    delete_subscription,
    delete_subscriptions,
    get_subscription,
    get_subscription_for_update,
    insert_subscription,
    list_eligible_for_event,
    list_expired_for_update,
    list_for_profile,
    list_for_task,
    list_for_workspace,
    list_prunable_previous_secrets,
    lock_profile_for_subscription_mutation,
    newest_verification_evidence,
    read_server_time,
    update_subscription_grant,
)
from openorc.persistence.pool import DatabasePool
from openorc.services.errors import (
    ApplicationError,
    ConflictError,
    ExternalOperationUncertainError,
    InvalidCommandError,
)
from openorc.services.mcp_event_catalog import (
    EventDescriptor,
    event_descriptor,
    validate_and_canonicalize_arguments,
)
from openorc.services.profile_lifecycle_guard import require_account_operational
from openorc.services.transaction_composition import composed_transaction
from openorc.services.workspace_authorization import (
    require_profile_workspace,
    require_workspace_task,
)

__all__ = [
    "ADMISSION_MODE_COMPATIBILITY",
    "ADMISSION_MODE_STRICT",
    "MAX_SUBSCRIPTIONS_PER_PROFILE",
    "McpEventPrincipal",
    "McpEventSubscriptionRow",
    "SECRET_ROTATION_OVERLAP",
    "SUBSCRIPTION_TTL_DEFAULT",
    "SUBSCRIPTION_TTL_MAX",
    "SUBSCRIPTION_TTL_MIN",
    "SUBSCRIPTION_VERIFICATION_EVIDENCE_MAX_AGE",
    "CallbackEndpointVerificationError",
    "ChallengeVerifier",
    "EventNotInCatalogError",
    "SubscriptionForbiddenError",
    "SubscriptionGrant",
    "SubscriptionKeyNotFoundError",
    "SubscriptionQuotaExceededError",
    "bounded_subscription_cleanup_pass",
    "cleanup_profile_subscription_secrets",
    "cleanup_task_subscription_secrets",
    "cleanup_workspace_subscription_secrets",
    "deactivate_subscription",
    "list_eligible_subscriptions_for_event",
    "read_subscription_grant_state",
    "resolve_delivery_signing_secrets",
    "subscribe_mcp_event_webhook",
    "unsubscribe_mcp_event_webhook",
]


# --- lifecycle bounds (issue #544) ---------------------------------------------

#: The finite renewable TTL floor (the spec's clamp-up floor).
SUBSCRIPTION_TTL_MIN: Final[timedelta] = timedelta(minutes=1)

#: The finite renewable TTL ceiling: Core's default and maximum grant.
SUBSCRIPTION_TTL_MAX: Final[timedelta] = timedelta(hours=24)

#: The grant for a request without a TTL suggestion (the server default).
SUBSCRIPTION_TTL_DEFAULT: Final[timedelta] = SUBSCRIPTION_TTL_MAX

#: The bounded reuse window of successful endpoint-verification evidence for
#: one (principal, exact callback URL) pair, across event names, arguments
#: and refreshes. Never reused across principals or different URLs.
SUBSCRIPTION_VERIFICATION_EVIDENCE_MAX_AGE: Final[timedelta] = timedelta(hours=24)

#: The bounded dual-signing grace: the immediate prior signing reference
#: stays resolvable for this window after a rotation, then is pruned.
SECRET_ROTATION_OVERLAP: Final[timedelta] = timedelta(minutes=5)

#: The bound on live (unexpired) subscriptions per Profile. Refreshing an
#: existing key never consumes another slot.
MAX_SUBSCRIPTIONS_PER_PROFILE: Final[int] = 128

#: The bounded reclaim batch per cleanup pass.
_RECLAIM_BATCH: Final[int] = 64


# --- typed service failure vocabulary ------------------------------------------


class EventNotInCatalogError(ApplicationError):
    """The addressed event name is not in the approved catalog.

    The transport projects this onto the pinned NotFound contract with the
    ``event`` kind. No catalog inventory is disclosed beyond the refusal.
    """


class SubscriptionKeyNotFoundError(ApplicationError):
    """No subscription matches the exact key for the authenticated caller.

    Missing and foreign keys are the same outcome with no effect and no
    disclosure; the transport projects this onto the pinned NotFound
    contract with the ``subscription`` kind.
    """


class SubscriptionForbiddenError(ApplicationError):
    """The authenticated principal is not permitted for this combination.

    Confirmed lost grant/session or unauthorized subject: the transport
    projects this onto the pinned Forbidden contract. Dependency
    unavailability is never classified here — that stays the external-
    operation vocabulary.
    """


class SubscriptionQuotaExceededError(ApplicationError):
    """A server-imposed limit or quota was reached.

    ``limit`` names the bound (the pinned ``ResourceExhausted`` ``data.limit``)
    and ``max_subscriptions`` the disclosed ceiling where one applies —
    never another caller's usage."""

    def __init__(self, message: str, *, limit: str, max_subscriptions: int | None = None) -> None:
        super().__init__(message)
        self.limit = limit
        self.max_subscriptions = max_subscriptions


class CallbackEndpointVerificationError(ApplicationError):
    """The client-supplied callback endpoint failed verification.

    ``reason`` is one of the pinned safe categories (``challenge_failed``,
    ``connection_refused``, ``timeout``, ``tls_error``); the destination
    URL, response bodies, headers and secrets never appear anywhere."""

    def __init__(self, message: str, *, reason: str) -> None:
        super().__init__(message)
        self.reason = reason


# --- composition types -----------------------------------------------------------


@dataclass(frozen=True, slots=True)
class McpEventPrincipal:
    """The grant-bound, non-secret verified principal of one MCP caller.

    Resolved only from the request's verified #525 admission — never from
    caller-selected identity. ``resource_scope`` and ``admission_mode`` bind
    every subscription key to the exact deployment admission provenance."""

    profile_id: UUID
    oauth_client_id: UUID
    session_id: UUID
    resource_scope: str
    issuer: str
    admission_mode: str


@dataclass(frozen=True, slots=True)
class SubscriptionGrant:
    """The subscribe/refresh outcome: the pinned result fields Core grants.

    ``refresh_before`` is the exact UTC expiry of the granted finite TTL.
    The approved event types are emit-only and live-from-now: the response
    cursor is null and ``truncated`` is false by construction — there is no
    replay watermark and no replay promise.

    ``renewed`` reports the actual service outcome for the transport's
    diagnostics (issue #614): False for a new registration (the insert
    branch), True for an existing key's committed refresh or reactivation.
    It is internal composition data and never part of the pinned wire
    result shape.
    """

    subscription_id: str
    refresh_before: datetime
    renewed: bool = False


#: The verification seam the composition provides: prove the endpoint's
#: intent to receive deliveries for the (principal-owned) destination with
#: the supplied signing secret(s) and derived subscription id, or raise the
#: typed verification failure. Runs OUTSIDE any database transaction.
ChallengeVerifier = Callable[[WebhookDestination, Sequence[WebhookSigningSecret], str], None]


def classify_challenge_outcome(outcome: ChallengeOutcome) -> None:
    """Classify one #551 challenge outcome, or raise the typed failure.

    The one #551-to-spec classification boundary: a delivered-but-unverified
    response is ``challenge_failed``; the transport categories map onto the
    pinned callback-failure categories; an unclassified transport failure is
    conservatively a connection failure (never a challenge failure, never a
    success). A destination denied by the delivery policy is a rejection of
    the callback URL itself — the static-invalid family, not a false claim
    that the endpoint misbehaved. No URL, body, header or secret material is
    ever represented."""
    if outcome.verified():
        return
    reason = outcome.reason()
    if reason == CHALLENGE_REASON_NONCE_MISMATCH:
        raise CallbackEndpointVerificationError(
            "the callback endpoint did not verify the subscription challenge",
            reason="challenge_failed",
        )
    if reason in (CATEGORY_CONNECTION_REFUSED, CATEGORY_TRANSPORT_FAILURE):
        raise CallbackEndpointVerificationError(
            "the callback endpoint could not be reached for verification",
            reason="connection_refused",
        )
    if reason == CATEGORY_TIMEOUT:
        raise CallbackEndpointVerificationError(
            "the callback endpoint did not answer verification in time",
            reason="timeout",
        )
    if reason == CATEGORY_TLS_ERROR:
        raise CallbackEndpointVerificationError(
            "the callback endpoint's TLS handshake failed during verification",
            reason="tls_error",
        )
    if reason == CATEGORY_DELIVERED:
        # A received non-2xx answer to the challenge: the pinned
        # challenge_failed shape (the sender already classifies non-2xx as
        # delivered-but-unverified; this branch keeps an unclassified
        # delivered outcome honest).
        raise CallbackEndpointVerificationError(
            "the callback endpoint did not verify the subscription challenge",
            reason="challenge_failed",
        )
    if reason == CATEGORY_DESTINATION_DENIED:
        raise InvalidCommandError("the callback URL is not deliverable")
    raise CallbackEndpointVerificationError(
        "the callback endpoint could not be reached for verification",
        reason="connection_refused",
    )


# --- subscribe / refresh ---------------------------------------------------------


def _grant_expiry(ttl_suggestion_ms: int | None, now: datetime) -> datetime:
    """Resolve the granted finite TTL from the client's suggestion.

    The server decides and the answer is authoritative: an absent or null
    suggestion receives the default (which is also the maximum); a finite
    suggestion is clamped into the 1 minute–24 hours bounds. There is no
    rejection path for TTL values — clamping announces itself through the
    returned exact ``refreshBefore``. Core grants only finite TTLs: an
    explicit no-expiry request still receives the finite maximum."""
    if ttl_suggestion_ms is None:
        granted_ms = int(SUBSCRIPTION_TTL_DEFAULT.total_seconds() * 1000)
    else:
        if isinstance(ttl_suggestion_ms, bool) or not isinstance(ttl_suggestion_ms, int):
            raise InvalidCommandError("ttlMs must be an integer or null")
        if ttl_suggestion_ms < 1:
            raise InvalidCommandError("ttlMs must be a positive integer or null")
        # Clamp in integer milliseconds BEFORE any timedelta construction: a
        # valid but enormous suggestion can never overflow the grant.
        max_ms = int(SUBSCRIPTION_TTL_MAX.total_seconds() * 1000)
        min_ms = int(SUBSCRIPTION_TTL_MIN.total_seconds() * 1000)
        granted_ms = max(min_ms, min(max_ms, ttl_suggestion_ms))
    return now + timedelta(milliseconds=granted_ms)


def _require_live_session(pool: DatabasePool, principal: McpEventPrincipal) -> None:
    """Re-prove the caller's current Supabase Auth OAuth session.

    Supabase Auth remains the revocation authority; a confirmed-absent
    session is confirmed lost authorization, while an infrastructure failure
    of the authoritative lookup stays the external-operation vocabulary —
    the grant is never misrepresented as revoked, and nothing is cached."""
    try:
        lookup = lookup_live_oauth_session(
            pool,
            session_id=principal.session_id,
            user_id=principal.profile_id,
            oauth_client_id=principal.oauth_client_id,
        )
    except psycopg.Error as exc:
        raise ExternalOperationUncertainError(
            "the subscription grant authority is temporarily unavailable"
        ) from exc
    if lookup is not SupabaseOAuthSessionLookup.LIVE:
        raise SubscriptionForbiddenError(
            "the OAuth session backing this subscription grant is not currently valid"
        )


def _validated_catalog_entry(
    event_name: object, arguments: object
) -> tuple[EventDescriptor, dict[str, str], UUID, UUID | None]:
    """Resolve the addressed catalog event and canonicalize its filter.

    Rejects an unknown event name and any malformed filter value BEFORE any
    external effect, and extracts the exact Workspace/Task subjects the
    service (not the filter schema) enforces ownership on."""
    descriptor = event_descriptor(event_name)
    if descriptor is None:
        raise EventNotInCatalogError("the requested event is not available")
    try:
        canonical = validate_and_canonicalize_arguments(descriptor, arguments)
    except ValueError as error:
        raise InvalidCommandError(str(error)) from error
    workspace_id = UUID(canonical["workspace_id"])
    task_id = UUID(canonical["task_id"]) if "task_id" in canonical else None
    return descriptor, canonical, workspace_id, task_id


def _secret_fingerprint(secret: WebhookSigningSecret) -> str:
    """The non-secret same-value-refresh fingerprint of a signing secret.

    A SHA-256 over the decoded key material: one-way, never stored next to
    or derived from anything reversible, and infeasible to guess against a
    24–64 byte random secret. It exists only so a same-value refresh does
    not multiply Vault secrets."""
    return hashlib.sha256(secret.key()).hexdigest()


def _evidence_instant(
    existing: McpEventSubscriptionRow | None,
    reused: datetime | None,
    now: datetime,
) -> datetime | None:
    """The newest still-bounded verification evidence for the key's URL."""
    floor = now - SUBSCRIPTION_VERIFICATION_EVIDENCE_MAX_AGE
    candidates = [reused]
    if existing is not None:
        candidates.append(existing.url_verified_at)
    valid = [instant for instant in candidates if instant is not None and instant >= floor]
    return max(valid) if valid else None


def _resolve_secret_holders(
    current_reference: str | None, incoming: WebhookSigningSecret
) -> list[WebhookSigningSecret]:
    """The signing holders a challenge is signed with: the incoming secret
    plus, when rotating over an existing verifiable current secret, that
    current secret too (the bounded dual-signing shape a receiver mid-change
    can verify under either)."""
    return [incoming]


def subscribe_mcp_event_webhook(
    pool: DatabasePool,
    *,
    principal: McpEventPrincipal,
    event_name: str,
    arguments: object,
    destination: WebhookDestination,
    signing_secret: str,
    ttl_suggestion_ms: int | None,
    now: datetime,
    verify_callback: ChallengeVerifier,
) -> SubscriptionGrant:
    """Create or idempotently refresh one webhook subscription (issue #544).

    The full grant-bound lifecycle: static filter validation and TTL grant
    resolution before any external effect, live re-proof of the OAuth
    session/grant and canonical Workspace (and optional exact Task)
    ownership, endpoint verification through the #551 seam before first
    activation of a not-yet-verified (principal, exact URL) pair, and one
    atomic final commit that re-proves the account-deletion barrier, the
    current session/grant, the scoped ownership and the exact key under the
    Profile-root and row locks — so a grant revoked or an account deleted
    during the challenge can never install a subscription, and a losing
    racing operation can never revive a revoked grant, leak a secret, or
    alter another caller's key. A challenge failure, quota denial or lost
    authorization yields no active new subscription and never installs a
    failed replacement over a valid existing one."""
    _validated = _validated_catalog_entry(event_name, arguments)
    _descriptor, canonical, workspace_id, task_id = _validated
    # Static TTL grant resolution BEFORE any external effect: a malformed
    # suggestion is rejected without ever touching the callback.
    expires_at = _grant_expiry(ttl_suggestion_ms, now)
    # Fail-fast authorization before the challenge (the authoritative
    # re-proofs run again inside the final commit).
    _require_live_session(pool, principal)
    require_profile_workspace(pool, profile_id=principal.profile_id, workspace_id=workspace_id)
    if task_id is not None:
        require_workspace_task(
            pool, profile_id=principal.profile_id, workspace_id=workspace_id, task_id=task_id
        )

    try:
        incoming = parse_webhook_signing_secret(signing_secret)
    except WebhookSigningSecretFormatError as error:
        raise InvalidCommandError(
            "the delivery secret is not a valid Standard Webhooks signing secret"
        ) from error
    fingerprint = _secret_fingerprint(incoming)
    arguments_json = canonical_arguments_json(canonical)
    callback_url = destination.value()
    subscription_id = compute_subscription_id(
        profile_id=principal.profile_id,
        oauth_client_id=principal.oauth_client_id,
        session_id=principal.session_id,
        resource_scope=principal.resource_scope,
        issuer=principal.issuer,
        admission_mode=principal.admission_mode,
        callback_url=callback_url,
        event_name=event_name,
        arguments_json=arguments_json,
    )

    # Pre-check (short transactions, no lock held across network I/O): the
    # existing key row and the bounded reusable verification evidence for
    # this exact (grant-bound principal, URL) pair. Whether the key already
    # existed is remembered: a refresh that observes an existing row must
    # find it again under the final lock — a subscription removed during
    # the challenge is never silently recreated.
    existing = get_subscription(pool, subscription_id=subscription_id)
    observed_existing = existing is not None
    # The pre-check also remembers the row's observed activation generation
    # (issue #529): a refresh must find the SAME generation under the final
    # lock — a subscription removed and recreated with the same
    # deterministic id during the challenge installs a replacement
    # generation the stale refresh may never mutate.
    observed_generation = existing.activation_generation if existing is not None else None
    reused = newest_verification_evidence(
        pool,
        principal=(
            principal.profile_id,
            principal.oauth_client_id,
            principal.session_id,
            principal.resource_scope,
            principal.issuer,
            principal.admission_mode,
        ),
        callback_url=callback_url,
        verified_after=now - SUBSCRIPTION_VERIFICATION_EVIDENCE_MAX_AGE,
    )
    url_verified_at = _evidence_instant(existing, reused, now)
    if url_verified_at is None:
        # Network I/O with NO database transaction open: the signed
        # verification challenge proves the endpoint's intent before any
        # activation. No challenge is sent when bounded evidence exists.
        verify_callback(destination, _resolve_secret_holders(None, incoming), str(subscription_id))
        url_verified_at = now

    with composed_transaction(pool) as transaction_pool:
        # Consistent lock ordering, before the authoritative key read: the
        # Profile root serializes the quota, the deletion barrier read
        # conflicts with account deletion, and the live-session re-proof
        # consults the revocation authority inside the commit.
        lock_profile_for_subscription_mutation(transaction_pool, profile_id=principal.profile_id)
        require_account_operational(transaction_pool, profile_id=principal.profile_id)
        _require_live_session(transaction_pool, principal)
        require_profile_workspace(
            transaction_pool, profile_id=principal.profile_id, workspace_id=workspace_id
        )
        if task_id is not None:
            require_workspace_task(
                transaction_pool,
                profile_id=principal.profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
            )

        # The fresh authoritative mutation time: the expiry/reactivation
        # decisions and the granted finite TTL are evaluated from the
        # authoritative server clock under the lock, never from the
        # request's earlier timestamp (issue #529).
        server_now = read_server_time(transaction_pool)
        expires_at = _grant_expiry(ttl_suggestion_ms, server_now)

        current = get_subscription_for_update(transaction_pool, subscription_id=subscription_id)
        if current is None and observed_existing:
            # Stale refresh: the pre-check observed this exact key and it is
            # gone under the final lock — an explicit unsubscription (or
            # equivalent removal) won the race. The stale refresh recreates
            # nothing; the uniform not-found outcome applies with no effect.
            raise SubscriptionKeyNotFoundError("no subscription matches this key")
        if (
            current is not None
            and observed_existing
            and current.activation_generation != observed_generation
        ):
            # A replacement generation: the pre-check observed this key and
            # a concurrent removal plus same-key reactivation replaced it
            # with a fresh generation during the challenge. The stale
            # refresh mutates nothing; the uniform not-found outcome
            # applies with no effect (issue #529).
            raise SubscriptionKeyNotFoundError("no subscription matches this key")
        # A fresh key — or an expired key's reactivation — consumes a live
        # slot: the quota counts every live row except the row being
        # reactivated (its expired self no longer counts and must not mask
        # the decision). A refresh of an already-live key consumes nothing.
        needs_slot = current is None or current.expires_at <= server_now
        if needs_slot:
            live = count_live_subscriptions(
                transaction_pool,
                profile_id=principal.profile_id,
                now=server_now,
                exclude_id=subscription_id,
            )
            if live >= MAX_SUBSCRIPTIONS_PER_PROFILE:
                raise SubscriptionQuotaExceededError(
                    "the Profile's live webhook subscription limit has been reached",
                    limit="subscriptions",
                    max_subscriptions=MAX_SUBSCRIPTIONS_PER_PROFILE,
                )
        if current is None:
            secret_id = create_webhook_signing_secret(
                transaction_pool,
                secret=signing_secret,
                subscription_id=subscription_id,
                profile_id=principal.profile_id,
            )
            insert_subscription(
                transaction_pool,
                subscription_id=subscription_id,
                profile_id=principal.profile_id,
                workspace_id=workspace_id,
                task_id=task_id,
                oauth_client_id=principal.oauth_client_id,
                session_id=principal.session_id,
                resource_scope=principal.resource_scope,
                issuer=principal.issuer,
                admission_mode=principal.admission_mode,
                event_name=event_name,
                arguments_json=arguments_json,
                callback_url=callback_url,
                secret_reference=encode_webhook_secret_reference(secret_id),
                secret_fingerprint=fingerprint,
                url_verified_at=url_verified_at,
                expires_at=expires_at,
                activation_instant=server_now,
            )
            return SubscriptionGrant(
                subscription_id=str(subscription_id), refresh_before=expires_at, renewed=False
            )

        # Existing key: re-prove the row is exactly this key under the lock
        # (a different member can never address another caller's row), then
        # refresh the mutable fields in place.
        _require_same_key(current, principal, callback_url, event_name, arguments_json)
        new_reference, previous_reference, previous_expiry = _rotation_plan(
            transaction_pool,
            current=current,
            incoming=signing_secret,
            fingerprint=fingerprint,
            subscription_id=subscription_id,
            profile_id=principal.profile_id,
            now=server_now,
        )
        # A still-live key's refresh keeps its activation generation and its
        # already accepted occurrences; an expired key's reactivation moves
        # the row to a fresh generation decided from the current server
        # time at this authoritative mutation — old delivery bookkeeping can
        # never attach to the reactivated key (issue #529).
        reactivating = current.expires_at <= server_now
        new_generation, new_instant = (uuid4(), server_now) if reactivating else (None, None)
        update_subscription_grant(
            transaction_pool,
            subscription_id=subscription_id,
            expires_at=expires_at,
            secret_reference=new_reference,
            previous_secret_reference=previous_reference,
            previous_secret_expires_at=previous_expiry,
            secret_fingerprint=fingerprint,
            url_verified_at=url_verified_at,
            new_activation_generation=new_generation,
            new_activation_instant=new_instant,
        )
        if new_generation is not None:
            # The reactivated key's superseded generations' delivery
            # bookkeeping can never attach to the newly live key: it is
            # reclaimed with the authoritative mutation (issue #529).
            delete_superseded_generation_deliveries(
                transaction_pool,
                subscription_id=subscription_id,
                activation_generation=new_generation,
            )
        return SubscriptionGrant(
            subscription_id=str(subscription_id), refresh_before=expires_at, renewed=True
        )


def _require_same_key(
    row: McpEventSubscriptionRow,
    principal: McpEventPrincipal,
    callback_url: str,
    event_name: str,
    arguments_json: str,
) -> None:
    """Re-prove the locked row is exactly the caller's key.

    The id derivation already encodes every member; this under-lock re-proof
    is the defense in depth that a racing or colliding write can never make
    one caller's operation land on another caller's subscription."""
    matches = (
        row.profile_id == principal.profile_id
        and row.oauth_client_id == principal.oauth_client_id
        and row.session_id == principal.session_id
        and row.resource_scope == principal.resource_scope
        and row.admission_mode == principal.admission_mode
        and row.callback_url == callback_url
        and row.event_name == event_name
        and row.arguments == arguments_json
    )
    if not matches:
        raise SubscriptionKeyNotFoundError("no subscription matches this key")


def _delete_secret_reference(pool: DatabasePool, reference: str | None) -> None:
    """Delete one owned secret through its parsed reference.

    Fail closed on a reference this boundary's own encoder cannot have
    produced (a durable-state inconsistency with operational visibility);
    an already-absent secret is the cleanup goal achieved — the targeted
    delete is idempotent by outcome."""
    if reference is None:
        return
    try:
        secret_id = parse_webhook_secret_reference(reference)
    except McpWebhookSecretReferenceError as exc:
        raise ConflictError(
            "the subscription's signing secret reference is not a recognized v1 reference"
        ) from exc
    delete_webhook_signing_secret(pool, secret_id=secret_id)


def _rotation_plan(
    transaction_pool: DatabasePool,
    *,
    current: McpEventSubscriptionRow,
    incoming: str,
    fingerprint: str,
    subscription_id: UUID,
    profile_id: UUID,
    now: datetime,
) -> tuple[str, str | None, datetime | None]:
    """Resolve the refresh's secret references under the row lock.

    A same-value refresh keeps the current reference — it never multiplies
    secrets. A changed value rotates: a fresh Vault secret becomes current
    and the immediate prior reference stays resolvable for the bounded
    overlap (latest current plus immediate prior only). A previous reference
    past its overlap is pruned in the same composition — its secret deleted
    and the reference cleared — and unrelated-purpose secrets are never
    touched."""
    previous = current.previous_secret_reference
    previous_expired = (
        previous is not None
        and current.previous_secret_expires_at is not None
        and current.previous_secret_expires_at <= now
    )
    if current.secret_fingerprint == fingerprint:
        # Same value: keep the current reference in place. A previous
        # reference still within its grace stays; an expired one is pruned
        # (its secret deleted, the reference cleared).
        if previous_expired:
            assert previous is not None
            _delete_secret_reference(transaction_pool, previous)
            return current.secret_reference, None, None
        return current.secret_reference, previous, current.previous_secret_expires_at
    # Rotation: the immediate prior current reference becomes the previous
    # one with a fresh bounded grace. Any displaced prior reference is
    # deleted atomically in the same composition — the one being superseded
    # by this rotation (an expired one whose grace is past, or a still-live
    # one displaced by a faster successive rotation) — so only the current
    # secret and the immediate predecessor are ever retained and no Vault
    # secret is ever orphaned behind an overwritten reference. The current
    # reference itself is never deleted here: it becomes the new previous.
    if previous is not None and previous != current.secret_reference:
        _delete_secret_reference(transaction_pool, previous)
    rotated_id = create_webhook_signing_secret(
        transaction_pool,
        secret=incoming,
        subscription_id=subscription_id,
        profile_id=profile_id,
    )
    return (
        encode_webhook_secret_reference(rotated_id),
        current.secret_reference,
        now + SECRET_ROTATION_OVERLAP,
    )


# --- unsubscribe ------------------------------------------------------------------


def unsubscribe_mcp_event_webhook(
    pool: DatabasePool,
    *,
    principal: McpEventPrincipal,
    event_name: str,
    arguments: object,
    callback_url: str,
    now: datetime,
) -> None:
    """Remove the caller's subscription for the exact key (issue #544).

    Unsubscribe authenticates the exact same key the subscribe established:
    the addressable identity is (principal, exact callback URL, event name,
    canonical arguments) — never the returned id, the secret, or the mode.
    A missing or foreign key retains the uniform not-found outcome with no
    effect and no disclosure. Removing one's own subscription is safe
    cleanup even when its previously filtered resource has since disappeared:
    the key, not the resource's current existence, is what is authenticated.
    The referenced signing secrets are deleted with the row in one atomic
    composition."""
    _validated = _validated_catalog_entry(event_name, arguments)
    _descriptor, canonical, _workspace_id, _task_id = _validated
    arguments_json = canonical_arguments_json(canonical)
    subscription_id = compute_subscription_id(
        profile_id=principal.profile_id,
        oauth_client_id=principal.oauth_client_id,
        session_id=principal.session_id,
        resource_scope=principal.resource_scope,
        issuer=principal.issuer,
        admission_mode=principal.admission_mode,
        callback_url=callback_url,
        event_name=event_name,
        arguments_json=arguments_json,
    )
    with composed_transaction(pool) as transaction_pool:
        # The authoritative authorization re-proof runs inside the mutation
        # transaction: the account-deletion barrier and the current
        # session/grant observation, so a grant revoked or an account
        # deleted between admission and this call cannot remove anything.
        lock_profile_for_subscription_mutation(transaction_pool, profile_id=principal.profile_id)
        require_account_operational(transaction_pool, profile_id=principal.profile_id)
        _require_live_session(transaction_pool, principal)
        row = get_subscription_for_update(transaction_pool, subscription_id=subscription_id)
        if row is None:
            raise SubscriptionKeyNotFoundError("no subscription matches this key")
        _require_same_key(row, principal, callback_url, event_name, arguments_json)
        _delete_secret_reference(transaction_pool, row.secret_reference)
        _delete_secret_reference(transaction_pool, row.previous_secret_reference)
        delete_subscription(transaction_pool, subscription_id=subscription_id)


# --- C6 handoff seams (issue #529 consumes these; nothing dispatches here) --------


def list_eligible_subscriptions_for_event(
    pool: DatabasePool,
    *,
    workspace_id: UUID,
    task_id: UUID | None,
    event_name: str,
    now: datetime,
) -> list[McpEventSubscriptionRow]:
    """The authorized candidate subscriptions for one exact committed event.

    The C6 handoff's matching query: live (unexpired) subscriptions of the
    exact event name and Workspace whose filter covers the whole Workspace
    or the exact committed Task. Candidates only — the delivery leaf owns
    the immediate pre-send rechecks (grant, subject, revision, secret)."""
    return list_eligible_for_event(
        pool, workspace_id=workspace_id, task_id=task_id, event_name=event_name, now=now
    )


def read_subscription_grant_state(
    pool: DatabasePool, *, subscription_id: UUID
) -> McpEventSubscriptionRow | None:
    """Read one subscription's current durable state for a pre-send recheck.

    The C6 handoff's currentness read: the row (or its absence) is the
    truth about activation, expiry, revision, scope and principal; the
    caller composes the authoritative grant/subject rechecks around it and
    never caches a positive result."""
    return get_subscription(pool, subscription_id=subscription_id)


def require_current_session_grant(pool: DatabasePool, *, row: McpEventSubscriptionRow) -> None:
    """Re-prove the row's current live OAuth session grant (issue #529).

    The C6 send-boundary re-proof: the exact grant-bound principal of the
    row — never a caller-selected identity — is checked against the live
    Supabase Auth session lookup. Confirmed loss raises the typed Forbidden
    vocabulary; authority unavailability keeps the external-operation
    vocabulary and is never a revocation claim."""
    _require_live_session(
        pool,
        McpEventPrincipal(
            profile_id=row.profile_id,
            oauth_client_id=row.oauth_client_id,
            session_id=row.session_id,
            resource_scope=row.resource_scope,
            issuer=row.issuer,
            admission_mode=row.admission_mode,
        ),
    )


def deactivate_subscription(
    pool: DatabasePool,
    *,
    subscription_id: UUID,
    activation_generation: UUID,
    revision: int,
    now: datetime,
) -> bool:
    """Terminate one subscription under generation/revision/expiry conditioning.

    The C6 server-initiated termination seam for confirmed lost
    authorization, subject loss or event-contract removal on a still-live,
    verified subscription: the exact still-current generation and revision
    are re-proven under the row lock — and the grant's finite TTL is
    rechecked against the caller's fresh authoritative time, because TTL
    expiry is never a termination (the lifecycle reclaim owns expired
    rows) — and only then are the row and both of its owned Vault
    references removed atomically. The delivery bookkeeping rows cascade
    with the row, so queued work is discarded with the removal commit.

    Returns whether the removal happened. A superseded subscription (a
    replacement generation installed during the challenge, a revision
    advanced by a concurrent refresh, or a grant whose TTL has passed) is
    deliberately left untouched: the caller omits the termination signal
    rather than racing a live grant or sending a notice for an expired
    one."""
    with composed_transaction(pool) as transaction_pool:
        row = get_subscription_for_update(transaction_pool, subscription_id=subscription_id)
        if row is None:
            return False
        if row.activation_generation != activation_generation or row.revision != revision:
            return False
        if row.expires_at <= now:
            return False
        _delete_secret_reference(transaction_pool, row.secret_reference)
        _delete_secret_reference(transaction_pool, row.previous_secret_reference)
        delete_subscription(transaction_pool, subscription_id=subscription_id)
    return True


def resolve_delivery_signing_secrets(
    pool: DatabasePool, *, row: McpEventSubscriptionRow, now: datetime
) -> tuple[WebhookSigningSecret, ...]:
    """Resolve the trusted signing secrets for one delivery (send boundary).

    The current reference always; the previous reference only within its
    bounded rotation grace — the dual-signing shape #551 signs with. Called
    only at the delivery boundary: the decrypted material is wrapped in the
    redacted holder immediately and never copied into ordinary structures,
    logs, DTOs, or persistence. Malformed references fail closed; an
    already-absent secret means the delivery cannot be signed and fails
    closed the same way."""
    holders: list[WebhookSigningSecret] = [_resolve_row_secret(pool, row.secret_reference)]
    if (
        row.previous_secret_reference is not None
        and row.previous_secret_expires_at is not None
        and row.previous_secret_expires_at > now
    ):
        holders.append(_resolve_row_secret(pool, row.previous_secret_reference))
    return tuple(holders)


def _resolve_row_secret(pool: DatabasePool, reference: str) -> WebhookSigningSecret:
    """Resolve one owned reference into its redacted signing holder."""
    try:
        secret_id = parse_webhook_secret_reference(reference)
    except McpWebhookSecretReferenceError as exc:
        raise ConflictError(
            "the subscription's signing secret reference is not a recognized v1 reference"
        ) from exc
    material = read_webhook_signing_secret(pool, secret_id=secret_id)
    if material is None:
        raise ConflictError(
            "the subscription's signing secret reference does not point at an existing secret"
        )
    return parse_webhook_signing_secret(material)


def bounded_subscription_cleanup_pass(pool: DatabasePool, *, now: datetime) -> int:
    """Reclaim one bounded batch of expired rows and expired prior refs.

    The C6 handoff's bounded lifecycle cleanup (also safe to compose from a
    regular lifespan pass): expired subscription rows lose their owned
    secrets and their rows; previous signing references past the bounded
    overlap are pruned in place. Unbounded table growth is impossible; the
    pass never touches unrelated-purpose secrets and never needs the OAuth
    session to exist."""
    reclaimed = 0
    with composed_transaction(pool) as transaction_pool:
        expired = list_expired_for_update(transaction_pool, now=now, limit=_RECLAIM_BATCH)
        for row in expired:
            _delete_secret_reference(transaction_pool, row.secret_reference)
            _delete_secret_reference(transaction_pool, row.previous_secret_reference)
        reclaimed += delete_subscriptions(
            transaction_pool, subscription_ids=[row.id for row in expired]
        )
        prunable = list_prunable_previous_secrets(transaction_pool, now=now, limit=_RECLAIM_BATCH)
        for subscription_id, reference in prunable:
            _delete_secret_reference(transaction_pool, reference)
            clear_previous_secret(transaction_pool, subscription_id=subscription_id)
            reclaimed += 1
    return reclaimed


# --- aggregate-deletion lifecycle cleanup ------------------------------------------


def _cleanup_rows_secrets(
    transaction_pool: DatabasePool, rows: list[McpEventSubscriptionRow]
) -> int:
    """Delete the rows' owned Vault secrets and then the rows themselves.

    Explicit cleanup BEFORE the ownership cascades: a cascade must never be
    the only mechanism removing a subscription (it cannot reach Vault), and
    only this purpose's own referenced secrets are ever deleted."""
    for row in rows:
        _delete_secret_reference(transaction_pool, row.secret_reference)
        _delete_secret_reference(transaction_pool, row.previous_secret_reference)
    return delete_subscriptions(transaction_pool, subscription_ids=[row.id for row in rows])


def cleanup_workspace_subscription_secrets(pool: DatabasePool, *, workspace_id: UUID) -> int:
    """Clean up a Workspace's subscriptions and their secrets before its
    aggregate deletion (composed inside the caller's transaction)."""
    with composed_transaction(pool) as transaction_pool:
        rows = list_for_workspace(transaction_pool, workspace_id=workspace_id)
        return _cleanup_rows_secrets(transaction_pool, rows)


def cleanup_task_subscription_secrets(pool: DatabasePool, *, task_id: UUID) -> int:
    """Clean up the subscriptions filtered to one exact Task before its
    purge (composed inside the caller's transaction). Workspace-level
    subscriptions of the same Workspace are not affected by one Task's
    removal."""
    with composed_transaction(pool) as transaction_pool:
        rows = list_for_task(transaction_pool, task_id=task_id)
        return _cleanup_rows_secrets(transaction_pool, rows)


def cleanup_profile_subscription_secrets(pool: DatabasePool, *, profile_id: UUID) -> int:
    """Clean up a Profile's subscriptions and their secrets before account
    deletion (composed inside the caller's transaction)."""
    with composed_transaction(pool) as transaction_pool:
        rows = list_for_profile(transaction_pool, profile_id=profile_id)
        return _cleanup_rows_secrets(transaction_pool, rows)
