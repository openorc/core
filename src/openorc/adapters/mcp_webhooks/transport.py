"""The one SSRF-safe outbound HTTPS POST boundary for MCP webhooks (issue #551).

The single network path both endpoint verification (#544/C5b) and every
later asynchronous delivery/retry/control envelope (#529/C6) consume. One
signed JSON POST to a supplied callback destination; no MCP handler, no
subscription database, no retry/scheduling/suspension policy lives here.

Safety contract:

- The destination hostname is resolved for **each** network attempt through
  the bounded resolution seam and every answer must be within the public
  delivery policy (:mod:`...resolution`); an empty, unparseable or mixed
  answer set is a classified pre-network denial — no request is made. An
  ambiguous or non-public answer can never lead to an unsafe connection.
- The connection is dialed **directly to one validated IP** with the
  original destination hostname used for TLS SNI and certificate
  validation, and as the Host header (with an explicit non-default port
  where the destination declares one). The HTTP layer never re-resolves the
  hostname: the validated TLS socket is injected into a standard-library
  ``http.client.HTTPConnection`` whose connect path is never invoked.
- No redirects are followed (3xx responses are returned as classified
  statuses), no automatic retries are made, no proxy of any kind is
  consulted, and TLS verification stays on. Environment proxy variables
  cannot affect the path by construction.
- Every attempt is bounded by an explicit monotonic end-to-end deadline:
  DNS admission/resolution, TCP connect, the TLS handshake, the request
  write and each bounded response read each use the **remaining** budget,
  recomputed between operations, so a stalled resolution or a continuously
  trickling peer cannot exceed the total attempt deadline. The outgoing
  body is capped and the response body is read in bounded chunks and
  discarded beyond the response cap — no arbitrary peer body is buffered.
  No database transaction is held across the network IO; the boundary is
  synchronous so callers may run it off any event loop.
- The result is classified safe evidence — categories plus the HTTP status
  when one was received — never a raw response object, exception, body, or
  the destination URL. The bounded response bytes are retained only for the
  in-package challenge seam (:mod:`...challenge`) and are excluded from the
  evidence's redacted representations.
"""

from __future__ import annotations

import contextlib
import http.client
import ipaddress
import socket
import ssl
import threading
import time
from collections.abc import Sequence
from typing import Protocol

from . import resolution, signing
from .destination import WebhookDestination
from .resolution import (
    WebhookDestinationAddressError,
    WebhookResolutionError,
    WebhookResolutionTimeout,
)
from .signing import WebhookSigningSecret

__all__ = [
    "CATEGORY_CONNECTION_REFUSED",
    "CATEGORY_DELIVERED",
    "CATEGORY_DESTINATION_DENIED",
    "CATEGORY_TIMEOUT",
    "CATEGORY_TLS_ERROR",
    "CATEGORY_TRANSPORT_FAILURE",
    "DEFAULT_ATTEMPT_DEADLINE_SECONDS",
    "MAX_OUTGOING_BODY_BYTES",
    "MAX_RESPONSE_BODY_BYTES",
    "OutboundWebhookClient",
    "WebhookPostEvidence",
]

#: Default end-to-end attempt deadline (challenge and every later envelope).
DEFAULT_ATTEMPT_DEADLINE_SECONDS = 5.0

#: The pinned outgoing signed-JSON body cap.
MAX_OUTGOING_BODY_BYTES = 256 * 1024

#: The pinned response-body cap (the challenge response bound).
MAX_RESPONSE_BODY_BYTES = 8 * 1024

_READ_CHUNK_BYTES = 4096

CATEGORY_DELIVERED = "delivered"
CATEGORY_CONNECTION_REFUSED = "connection_refused"
CATEGORY_TIMEOUT = "timeout"
CATEGORY_TLS_ERROR = "tls_error"
CATEGORY_TRANSPORT_FAILURE = "transport_failure"
CATEGORY_DESTINATION_DENIED = "destination_denied"


class WebhookPostEvidence:
    """Classified safe evidence of one outbound POST attempt.

    ``category`` is one of the fixed safe categories and ``status`` carries
    the HTTP status whenever one was received (including 3xx statuses,
    which are never followed). The evidence never carries the destination
    URL, request headers, raw exception text or response material in its
    representations. The bounded response bytes are an internal channel for
    the in-package challenge verification seam only; callers of the
    boundary classify and discard.

    ``retry_after_delay`` is the C6 (issue #529) narrow extension: when the
    receiver supplied a well-formed ``Retry-After`` header, the evidence
    yields only a validated, bounded non-negative delay in seconds — a
    delta-seconds value or an HTTP-date relative to the attempt. Malformed,
    negative, or unbounded guidance yields ``None``; the raw header value is
    never represented, and the delay never widens the attempt deadline or
    weakens the signature, DNS, or TLS guarantees."""

    __slots__ = ("_category", "_response_body", "_retry_after_seconds", "_status")

    #: The pinned sanity bound on an accepted receiver delay: a larger
    #: ``Retry-After`` is ignored (the caller falls back to base backoff).
    MAX_RETRY_AFTER_SECONDS = 86400.0

    def __init__(
        self,
        category: str,
        status: int | None,
        response_body: bytes = b"",
        *,
        retry_after_seconds: float | None = None,
    ) -> None:
        self._category = category
        self._status = status
        self._response_body = response_body
        self._retry_after_seconds = retry_after_seconds

    def category(self) -> str:
        """Return the fixed safe transport category."""
        return self._category

    def status(self) -> int | None:
        """Return the received HTTP status, when one was received."""
        return self._status

    def delivered(self) -> bool:
        """Return whether the attempt received a successful 2xx status."""
        return self._category == CATEGORY_DELIVERED and (
            self._status is not None and 200 <= self._status < 300
        )

    def retry_after_delay(self) -> float | None:
        """The validated bounded ``Retry-After`` delay in seconds, or None.

        Only a well-formed receiver-supplied delay yields a value; it is
        advisory scheduling guidance for a retryable outcome, never an
        authorization, and never observed beyond the pinned bound."""
        return self._retry_after_seconds

    def response_body_for_challenge_verification(self) -> bytes:
        """The bounded response body, reserved for the in-package challenge seam.

        Deliberately package-private API: ordinary event delivery
        classifies the received HTTP status and never inspects or surfaces
        an arbitrary receiver response body (#551).
        """
        return self._response_body

    def __repr__(self) -> str:
        return f"WebhookPostEvidence(category={self._category!r}, status={self._status!r})"

    def __str__(self) -> str:
        return repr(self)


def _parse_retry_after(value: str | None, now: float) -> float | None:
    """Validate one received ``Retry-After`` value into a bounded delay.

    Delta-seconds values are honored directly (clamped to the pinned sane
    maximum); HTTP-date values are converted to a delay relative to the
    attempt's clock reading. Missing, malformed, or non-finite guidance —
    and any negative or over-the-bound result — yields ``None``. The raw
    header value is never represented anywhere."""
    if value is None:
        return None
    try:
        if value.isdigit():
            delay = float(value)
        else:
            from email.utils import parsedate_to_datetime

            parsed = parsedate_to_datetime(value)
            if parsed is None:
                return None
            delay = parsed.timestamp() - now
    except (TypeError, ValueError, OverflowError):
        return None
    if delay <= 0 or delay > WebhookPostEvidence.MAX_RETRY_AFTER_SECONDS:
        return None
    return delay


class HostResolver(Protocol):
    """The structural resolution seam the transport composes (per attempt)."""

    def resolve(self, host: str, budget_seconds: float) -> Sequence[str]: ...


def _dial(address: str, port: int, timeout: float) -> socket.socket:
    """Dial one validated IP address directly (the module dial seam for tests)."""
    return socket.create_connection((address, port), timeout=timeout)


class OutboundWebhookClient:
    """The one SSRF-safe outbound signed-JSON POST boundary.

    Every attempt re-resolves the destination through the bounded resolver,
    validates every answer against the public delivery policy, dials the
    validated IP directly with original-hostname TLS, and classifies the
    outcome into safe evidence. Default limits are the pinned caps; they
    may only be tightened, never loosened, at construction.
    """

    def __init__(
        self,
        *,
        resolver: HostResolver | None = None,
        deadline_seconds: float = DEFAULT_ATTEMPT_DEADLINE_SECONDS,
        max_outgoing_body_bytes: int = MAX_OUTGOING_BODY_BYTES,
        max_response_body_bytes: int = MAX_RESPONSE_BODY_BYTES,
    ) -> None:
        if not 0 < deadline_seconds <= DEFAULT_ATTEMPT_DEADLINE_SECONDS:
            raise ValueError(
                "the attempt deadline must be positive and within the pinned 5-second budget"
            )
        if not 0 < max_outgoing_body_bytes <= MAX_OUTGOING_BODY_BYTES:
            raise ValueError(
                "the outgoing body cap must be positive and within the pinned 256 KiB cap"
            )
        if not 0 < max_response_body_bytes <= MAX_RESPONSE_BODY_BYTES:
            raise ValueError("the response cap must be positive and within the pinned 8 KiB cap")
        self._resolver = resolver or resolution.BoundedHostResolver()
        self._deadline_seconds = deadline_seconds
        self._max_outgoing_body_bytes = max_outgoing_body_bytes
        self._max_response_body_bytes = max_response_body_bytes
        self._tls_context = ssl.create_default_context()

    def post(
        self,
        destination: WebhookDestination,
        body: bytes,
        *,
        subscription_id: str,
        message_id: str,
        secrets: list[WebhookSigningSecret] | tuple[WebhookSigningSecret, ...],
        read_response_body: bool = False,
    ) -> WebhookPostEvidence:
        """Post one signed JSON envelope to the destination.

        The outbound header set is constructed **here**, from the signing
        contract (:func:`...signing.delivery_request_headers`, with a fresh
        timestamp and signature for this attempt) and the validated
        destination (the Host header). Callers cannot supply arbitrary
        headers, override Host, or add authorization, cookies or other
        material: #551 prohibits caller-supplied extra authorization or
        arbitrary request methods on the shared boundary.

        ``body`` must be the exact signed serialized UTF-8 bytes. The
        attempt either receives an HTTP status (classified ``delivered``
        regardless of the status value; redirects are never followed) or
        ends in one of the safe failure categories. Ordinary event delivery
        classifies the received status without reading the receiver body;
        only the in-package challenge seam passes
        ``read_response_body=True``. Programming errors (wrong body type,
        an oversized body, a non-validated destination) raise a
        ``ValueError`` before any network action.
        """
        if not isinstance(body, bytes):
            raise ValueError("the outbound body must be exact serialized bytes")
        if len(body) > self._max_outgoing_body_bytes:
            raise ValueError("the outbound body exceeds the pinned outgoing cap")
        if not isinstance(destination, WebhookDestination):
            raise ValueError("the outbound destination must be a validated destination")
        timestamp = int(time.time())
        headers = signing.delivery_request_headers(
            subscription_id, message_id, timestamp, body, secrets
        )
        deadline = time.monotonic() + self._deadline_seconds
        denial, target = self._resolve_target(destination, deadline)
        if target is None:
            assert denial is not None
            return denial
        return self._attempt(destination, target, body, headers, deadline, read_response_body)

    def _resolve_target(
        self, destination: WebhookDestination, deadline: float
    ) -> tuple[WebhookPostEvidence | None, ipaddress.IPv4Address | ipaddress.IPv6Address | None]:
        """Resolve and validate one attempt's destination, or classify its denial.

        Returns ``(evidence, None)`` for a classified pre-network outcome or
        ``(None, address)`` with one validated public address to dial.
        Address-literal destinations skip resolution entirely: the literal
        was validated at parse time and is re-checked here on every attempt.
        """
        remaining = deadline - time.monotonic()
        literal = destination.literal_address()
        if literal is not None:
            if not resolution.address_is_deliverable(literal):
                return WebhookPostEvidence(CATEGORY_DESTINATION_DENIED, None), None
            return None, literal
        try:
            answers = self._resolver.resolve(destination.hostname(), remaining)
        except WebhookResolutionTimeout:
            return WebhookPostEvidence(CATEGORY_TIMEOUT, None), None
        except (WebhookDestinationAddressError, WebhookResolutionError):
            return WebhookPostEvidence(CATEGORY_DESTINATION_DENIED, None), None
        try:
            validated = resolution.deliverable_addresses(answers)
        except WebhookDestinationAddressError:
            return WebhookPostEvidence(CATEGORY_DESTINATION_DENIED, None), None
        return None, validated[0]

    def _attempt(
        self,
        destination: WebhookDestination,
        target: ipaddress.IPv4Address | ipaddress.IPv6Address,
        body: bytes,
        headers: dict[str, str],
        deadline: float,
        read_response_body: bool,
    ) -> WebhookPostEvidence:
        """Dial, TLS-wrap and POST to the validated IP within the end-to-end budget."""
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return WebhookPostEvidence(CATEGORY_TIMEOUT, None)
        try:
            socket_ = _dial(str(target), destination.port(), remaining)
        except ConnectionRefusedError:
            return WebhookPostEvidence(CATEGORY_CONNECTION_REFUSED, None)
        except TimeoutError:
            return WebhookPostEvidence(CATEGORY_TIMEOUT, None)
        except OSError:
            return WebhookPostEvidence(CATEGORY_TRANSPORT_FAILURE, None)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            socket_.close()
            return WebhookPostEvidence(CATEGORY_TIMEOUT, None)
        try:
            socket_.settimeout(remaining)
            tls_socket = self._tls_context.wrap_socket(
                socket_, server_hostname=destination.hostname()
            )
        except ssl.SSLError:
            socket_.close()
            return WebhookPostEvidence(CATEGORY_TLS_ERROR, None)
        except TimeoutError:
            socket_.close()
            return WebhookPostEvidence(CATEGORY_TIMEOUT, None)
        except OSError:
            socket_.close()
            return WebhookPostEvidence(CATEGORY_TRANSPORT_FAILURE, None)
        try:
            return self._exchange(
                tls_socket, destination, body, headers, deadline, read_response_body
            )
        finally:
            with contextlib.suppress(OSError):
                tls_socket.close()

    def _exchange(
        self,
        tls_socket: ssl.SSLSocket,
        destination: WebhookDestination,
        body: bytes,
        headers: dict[str, str],
        deadline: float,
        read_response_body: bool,
    ) -> WebhookPostEvidence:
        """Issue the POST over the validated TLS socket and bound the response.

        The Host header is derived exclusively from the validated
        destination. The absolute end-to-end deadline is enforced across
        the whole HTTP processing — request write, status line and headers
        included — by a deadline watchdog that closes the validated socket
        at the deadline: a peer trickling status-line or header bytes one
        fragment at a time still consumes the budget monotonically and can
        never stretch the attempt past the pinned deadline.
        """
        host_header = destination.hostname()
        if destination.port() != 443:
            host_header = f"{host_header}:{destination.port()}"
        sent_headers = dict(headers)
        sent_headers["Host"] = host_header
        connection = http.client.HTTPConnection(destination.hostname())
        # The validated TLS socket is injected directly: the HTTP layer's
        # connect path (and with it any implicit re-resolution) is never
        # invoked for this attempt.
        connection.sock = tls_socket
        deadline_fired = threading.Event()
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return WebhookPostEvidence(CATEGORY_TIMEOUT, None)
        watchdog = threading.Timer(
            remaining, self._close_at_deadline, args=(tls_socket, deadline_fired)
        )
        watchdog.daemon = True
        watchdog.start()
        status: int | None = None
        response: http.client.HTTPResponse | None = None
        try:
            try:
                connection.request(
                    "POST", destination.request_path(), body=body, headers=sent_headers
                )
                response = connection.getresponse()
                status = response.status
                if deadline_fired.is_set():
                    return WebhookPostEvidence(CATEGORY_TIMEOUT, status)
            except TimeoutError:
                return WebhookPostEvidence(CATEGORY_TIMEOUT, status)
            except (http.client.HTTPException, ConnectionError, OSError):
                if deadline_fired.is_set():
                    return WebhookPostEvidence(CATEGORY_TIMEOUT, status)
                return WebhookPostEvidence(CATEGORY_TRANSPORT_FAILURE, status)
            # The watchdog stays active through the challenge-body phase:
            # the whole exchange remains inside the absolute deadline.
            return self._read_response(
                response, status, deadline, tls_socket, deadline_fired, read_response_body
            )
        finally:
            watchdog.cancel()
            if deadline_fired.is_set():
                with contextlib.suppress(OSError):
                    tls_socket.close()

    def _close_at_deadline(
        self, tls_socket: ssl.SSLSocket, deadline_fired: threading.Event
    ) -> None:
        """Actively interrupt blocked network operations at the deadline.

        Closing the socket alone cannot interrupt a buffered read while the
        HTTP response holds a socket file reference. The watchdog instead
        marks the cause, shrinks the socket timeout so the next read fires
        immediately against a trickling peer, and shuts the connection down
        at the transport level so an in-progress or pending read fails at
        once — every subsequent operation then classifies as a deadline
        timeout via the fired marker.
        """
        deadline_fired.set()
        with contextlib.suppress(OSError):
            tls_socket.settimeout(0.01)
        with contextlib.suppress(OSError):
            tls_socket.shutdown(socket.SHUT_RDWR)

    def _read_response(
        self,
        response: http.client.HTTPResponse,
        status: int,
        deadline: float,
        tls_socket: ssl.SSLSocket,
        deadline_fired: threading.Event,
        read_response_body: bool,
    ) -> WebhookPostEvidence:
        """Classify the received status; optionally read the bounded body.

        Ordinary event delivery classifies the received HTTP status without
        reading the receiver response body at all. Only the in-package
        challenge seam requests the body, which is then read in bounded
        chunks within the remaining budget (recomputed per chunk), with the
        deadline watchdog still enforcing the absolute bound. Body bytes
        beyond the response cap are read only as a bounded excess check and
        discarded — nothing arbitrary is buffered or surfaced.

        The received ``Retry-After`` header — when one exists — is validated
        once here into the bounded typed delay the evidence yields; the raw
        value is never represented or surfaced (issue #529).
        """
        retry_delay = self._validated_retry_after(response)
        if not read_response_body:
            return WebhookPostEvidence(CATEGORY_DELIVERED, status, retry_after_seconds=retry_delay)
        chunks = bytearray()
        response_oversized = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or deadline_fired.is_set():
                return WebhookPostEvidence(
                    CATEGORY_TIMEOUT,
                    status,
                    bytes(chunks[: self._max_response_body_bytes]),
                )
            try:
                tls_socket.settimeout(remaining)
            except OSError:
                if deadline_fired.is_set():
                    return WebhookPostEvidence(
                        CATEGORY_TIMEOUT,
                        status,
                        bytes(chunks[: self._max_response_body_bytes]),
                    )
                # The HTTP layer drained the response and closed the
                # underlying socket; the buffered body is complete.
                break
            try:
                chunk = response.read1(min(_READ_CHUNK_BYTES, self._max_response_body_bytes + 1))
            except TimeoutError:
                return WebhookPostEvidence(CATEGORY_TIMEOUT, status)
            except (http.client.HTTPException, ConnectionError, OSError):
                if deadline_fired.is_set():
                    return WebhookPostEvidence(CATEGORY_TIMEOUT, status)
                return WebhookPostEvidence(CATEGORY_TRANSPORT_FAILURE, status)
            # A watchdog-induced shutdown can surface as a clean EOF: the
            # deadline state is rechecked immediately after the read
            # returns, before an empty chunk is interpreted as successful
            # end-of-body.
            if deadline_fired.is_set() or deadline - time.monotonic() <= 0:
                return WebhookPostEvidence(
                    CATEGORY_TIMEOUT,
                    status,
                    bytes(chunks[: self._max_response_body_bytes]),
                )
            if not chunk:
                break
            chunks += chunk
            if len(chunks) > self._max_response_body_bytes:
                response_oversized = True
                break
        if response_oversized:
            # A response beyond the pinned cap is an other-safe-transport
            # failure; the bounded prefix is retained only for the challenge
            # seam and never surfaced by callers.
            return WebhookPostEvidence(
                CATEGORY_TRANSPORT_FAILURE, status, retry_after_seconds=retry_delay
            )
        return WebhookPostEvidence(
            CATEGORY_DELIVERED, status, bytes(chunks), retry_after_seconds=retry_delay
        )

    def _validated_retry_after(self, response: http.client.HTTPResponse) -> float | None:
        """Validate one received ``Retry-After`` header defensively.

        Only a complete, well-formed header value yields a bounded typed
        delay; any failure of the header read itself yields None. The raw
        value never escapes this boundary."""
        try:
            return _parse_retry_after(response.headers.get("Retry-After"), time.time())
        except (http.client.HTTPException, OSError, ValueError):  # pragma: no cover
            return None
