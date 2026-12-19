"""MCP webhook destination resolution and address delivery policy (issue #551).

Resolution is a **per-attempt** obligation: the destination hostname is
resolved for every network attempt (challenge, delivery, retry or control
envelope), never cached, so a DNS-rebinding attacker cannot return a public
answer at subscribe time and a private answer at delivery time.

Contract:

- Every resolved answer must be a parseable IP address within the public/
  global-unicast delivery policy (:func:`address_is_deliverable`, the IANA
  special-purpose registries: loopback, private, link-local, unspecified,
  multicast, reserved, and other non-public ranges all fail closed).
  IPv4-mapped and IPv4-compatible IPv6 representations fail closed.
- Ambiguity cannot lead to an unsafe request: an empty answer set, an
  unparseable answer, or any mixture of permitted and non-permitted answers
  is a typed rejection of the whole attempt — no partial use, no picking.
- The default resolver wraps the standard library ``getaddrinfo`` behind a
  bounded admission gate: at most a fixed small number of concurrent
  resolution tasks are ever active **or queued** (semaphore admission before
  submission), an attempt whose admission or resolution outlives its
  remaining time budget is abandoned as a typed timeout, and abandoned work
  never accumulates unbounded background tasks (a resolution always runs to
  completion in its fixed-cap worker and releases its slot).
- Errors carry only safe content: they never echo the hostname, the
  resolved addresses, or the destination URL.
"""

from __future__ import annotations

import concurrent.futures
import ipaddress
import socket
import threading
import time
from collections.abc import Callable, Sequence
from typing import Any

__all__ = [
    "BoundedHostResolver",
    "WebhookDestinationAddressError",
    "WebhookResolutionCapacityTimeout",
    "WebhookResolutionError",
    "WebhookResolutionTimeout",
    "address_is_deliverable",
    "deliverable_addresses",
]


class WebhookDestinationAddressError(ValueError):
    """A resolved or literal destination address failed the public delivery policy."""


class WebhookResolutionError(ValueError):
    """The destination hostname could not be resolved to a safe unambiguous answer."""


class WebhookResolutionTimeout(Exception):
    """Resolution admission or completion outlived the attempt's time budget."""


class WebhookResolutionCapacityTimeout(WebhookResolutionTimeout):
    """Resolution admission could not be granted within the attempt's time budget."""


def address_is_deliverable(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return whether one address is within the public delivery policy.

    The policy is the global-unicast notion of the IANA IPv4 and IPv6
    special-purpose address registries: loopback, private, link-local,
    unspecified, multicast, reserved, scoped and other non-public ranges
    are not deliverable. Prohibited classes are rejected explicitly —
    ``is_global`` alone is not the contract, because Python classifies
    some multicast and special-purpose IPv6 addresses as global. IPv4-
    mapped and IPv4-compatible IPv6 representations, IPv6 site-local
    (``fec0::/10``), and the 6to4/Teredo transition ranges fail closed as
    non-public representations.
    """
    if address.is_multicast or address.is_reserved or address.is_unspecified:
        return False
    if address.is_loopback or address.is_link_local or address.is_private:
        return False
    if isinstance(address, ipaddress.IPv6Address):
        if address.scope_id is not None:
            # A globally addressed literal carrying a local interface scope
            # is a scoped representation, not a public unicast destination.
            return False
        if address.ipv4_mapped is not None:
            return False
        if address.packed[:12] == b"\x00" * 12:
            # IPv4-compatible (::a.b.c.d) and other zero-prefix
            # representations are not public unicast forms.
            return False
        if address.is_site_local:
            return False
        if address in _IPV6_TRANSITION_NETWORKS:
            return False
    return address.is_global


# Scoped/transition IPv6 representations outside the ordinary unicast
# space (IANA special-purpose: 6to4 and Teredo transition technologies).
_IPV6_TRANSITION_NETWORKS = (
    ipaddress.IPv6Network("2002::/16"),
    ipaddress.IPv6Network("2001:0::/32"),
)


def deliverable_addresses(
    answers: Sequence[str],
) -> list[ipaddress.IPv4Address | ipaddress.IPv6Address]:
    """Validate a complete resolution answer set against the delivery policy.

    Every answer must parse as an IP address and be deliverable; the whole
    set is rejected (typed :class:`WebhookDestinationAddressError`) when it
    is empty, when any answer is unparseable or non-deliverable, or when the
    set is otherwise ambiguous. The returned list holds only permitted
    public addresses; errors never echo the answer values.
    """
    if not answers:
        raise WebhookDestinationAddressError("the destination resolution returned no addresses")
    parsed: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = []
    for answer in answers:
        try:
            address = ipaddress.ip_address(answer)
        except ValueError:
            raise WebhookDestinationAddressError(
                "the destination resolution returned an unparseable address"
            ) from None
        if not address_is_deliverable(address):
            raise WebhookDestinationAddressError(
                "the destination resolution returned a non-deliverable address"
            )
        parsed.append(address)
    return parsed


ResolveCall = Callable[..., Sequence[tuple[Any, ...]]]


def _getaddrinfo_answers(host: str, resolve_call: ResolveCall) -> list[str]:
    """Run one bounded resolution and extract the unique address strings."""
    try:
        results = resolve_call(host, 0, 0, socket.SOCK_STREAM)
    except OSError as error:
        raise WebhookResolutionError("the destination could not be resolved") from error
    answers: list[str] = []
    for result in results:
        sockaddr = result[4]
        if not sockaddr:
            continue
        address = sockaddr[0]
        if address and address not in answers:
            answers.append(address)
    return answers


class BoundedHostResolver:
    """The bounded default resolver for destination hostnames.

    Admission is bounded both for active workers and for queued work: a
    fixed-capacity semaphore is acquired **before** the resolution task is
    submitted, so at most ``max_concurrent`` tasks are ever in flight and
    the bounded worker queue never grows beyond that cap. A caller that
    cannot be admitted, or whose resolution does not complete, within its
    remaining time budget is abandoned with a typed timeout; the in-flight
    resolution finishes in its fixed-cap worker and releases its slot, so
    no unbounded background accumulation occurs. Results are never cached.
    """

    def __init__(
        self,
        *,
        resolve_call: ResolveCall | None = None,
        max_concurrent: int = 2,
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("the resolution concurrency bound must be at least one")
        self._resolve_call: ResolveCall = resolve_call or socket.getaddrinfo
        self._max_concurrent = max_concurrent
        self._slots = threading.BoundedSemaphore(max_concurrent)
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=max_concurrent,
            thread_name_prefix="openorc-webhook-resolution",
        )

    def resolve(self, host: str, budget_seconds: float) -> list[str]:
        """Resolve one hostname within the attempt's remaining time budget.

        One absolute deadline governs both the admission wait and the
        resolution itself. Admission is retained until the resolution task
        completes — a caller whose wait is abandoned never releases the
        slot — so repeated timeouts cannot accumulate unbounded queued or
        active resolution work beyond the fixed admission bound. Raises
        :class:`WebhookResolutionCapacityTimeout` when admission is not
        granted in budget, :class:`WebhookResolutionTimeout` when the
        resolution does not complete in budget, or
        :class:`WebhookResolutionError` when the answer set is empty.
        """
        if budget_seconds <= 0:
            raise WebhookResolutionTimeout("the resolution time budget is exhausted")
        deadline = time.monotonic() + budget_seconds
        remaining = deadline - time.monotonic()
        if not self._slots.acquire(timeout=remaining):
            raise WebhookResolutionCapacityTimeout(
                "the resolution admission bound could not be granted in budget"
            )
        try:
            future = self._pool.submit(self._resolve_task, host)
        except BaseException:
            # Only a failed submission abandons the slot here; an abandoned
            # wait below keeps the slot until the task completes.
            self._slots.release()
            raise
        try:
            answers = future.result(timeout=max(0.0, deadline - time.monotonic()))
        except concurrent.futures.TimeoutError:
            raise WebhookResolutionTimeout("the resolution did not complete in budget") from None
        if not answers:
            raise WebhookResolutionError("the destination resolution returned no addresses")
        return answers

    def _resolve_task(self, host: str) -> list[str]:
        """Run one resolution and release its admission slot on completion."""
        try:
            return _getaddrinfo_answers(host, self._resolve_call)
        finally:
            self._slots.release()

    def active_bound(self) -> int:
        """Return the fixed admission bound (active and queued work together)."""
        return self._max_concurrent

    def shutdown(self) -> None:
        """Release the bounded worker pool (composition-root teardown)."""
        self._pool.shutdown(wait=False)
