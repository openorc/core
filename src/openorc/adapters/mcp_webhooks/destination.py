"""MCP webhook callback destination validation (issue #551).

The single parsing/validation primitive for the client-supplied MCP Events
callback URL (SEP-3415 Final, pinned snapshot ``537c03d0815f422ce2b347651185164d53abbd32``).
A destination is accepted only as an unambiguous absolute ``https://`` URL;
the validated value is preserved **verbatim** (including path and query) as
the routing destination for every later signed POST.

Contract:

- HTTPS only, no HTTP/loopback exception, even for self-hosters. Non-https
  callback URLs are a typed rejection before any network action.
- No secret-bearing or ambiguous URL components: userinfo (``user:pass@``)
  and fragments are rejected; a query component is allowed and preserved,
  because the MCP callback destination is a routing URL whose exact bytes
  must be preserved. Whitespace and control characters anywhere are rejected.
- Host forms: DNS names, strict dotted-quad IPv4 literals, and bracketed
  IPv6 literals. Ambiguous or obfuscated address syntax fails closed:
  all-numeric forms that are not strict dotted quads, hex/octal-style
  numeric hosts, purely numeric final labels, empty or trailing/leading
  dot labels, and non-ASCII/IDN forms are all rejected outright — the
  network resolver must never get to reinterpret a numeric form.
- Address-literal destinations (IPv4/IPv6) are validated against the same
  public/global-unicast delivery policy as resolved answers
  (:mod:`openorc.adapters.mcp_webhooks.resolution`): non-public literals
  fail closed at parse time, before any resolver can be consulted.
- Parsing is never a safety property by itself: the destination is only a
  routing target. Delivery-time safety (resolution, IP policy, direct
  validated-IP connection) lives in :mod:`...resolution` and
  :mod:`...transport`, and runs on **every** network attempt.
- Errors carry only safe content: they name the failing aspect and never
  echo the raw URL value, so a malformed or secret-bearing URL cannot leak
  through an error message. The destination holder's ``repr``/``str`` are
  redacted.
"""

from __future__ import annotations

import ipaddress
import re
from urllib.parse import urlsplit

from . import resolution

__all__ = [
    "WebhookDestination",
    "WebhookDestinationError",
    "parse_webhook_destination_url",
]


class WebhookDestinationError(ValueError):
    """A supplied MCP webhook callback destination is absent in shape or malformed."""


# One DNS label: letters/digits with interior hyphens only, 1-63 characters.
_HOSTNAME_LABEL_PATTERN = re.compile(r"(?!-)[A-Za-z0-9-]{1,63}(?<!-)")


def _reject_undeliverable_literal(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> None:
    """Apply the public delivery policy to an address-literal destination."""
    if not resolution.address_is_deliverable(address):
        raise WebhookDestinationError(
            "the webhook destination literal address is not a permitted public address"
        )


def _validate_destination_host(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """Validate the destination hostname syntax and classify address literals.

    Returns the parsed IP address for literal destinations (validated against
    the public delivery policy here), or ``None`` for a DNS name that the
    resolver must resolve per attempt. Raises :class:`WebhookDestinationError`
    for every ambiguous or malformed form; errors never echo the host value.
    """
    if ":" in host:
        # Bracketed IPv6 literals arrive unbracketed through split.hostname.
        try:
            address = ipaddress.IPv6Address(host)
        except ValueError:
            raise WebhookDestinationError(
                "the webhook destination host is not a valid bracketed IPv6 literal"
            ) from None
        _reject_undeliverable_literal(address)
        return address
    if not host or "." not in host or host.startswith(".") or host.endswith("."):
        raise WebhookDestinationError(
            "the webhook destination host must be a fully qualified DNS name"
            " or a public address literal"
        )
    labels = host.split(".")
    if any(_HOSTNAME_LABEL_PATTERN.fullmatch(label) is None for label in labels):
        raise WebhookDestinationError("the webhook destination host is not a valid DNS hostname")
    if len(host) > 253:
        raise WebhookDestinationError(
            "the webhook destination host exceeds the DNS name length bound"
        )
    if all(character in "0123456789." for character in host):
        # All-numeric/dotted forms are IPv4 attempts: require a strict
        # dotted-quad literal (rejects out-of-range octets and the
        # abbreviated/decimal integer forms such as "127.1" or "2130706433").
        try:
            address = ipaddress.IPv4Address(host)
        except ValueError:
            raise WebhookDestinationError(
                "the webhook destination host is an ambiguous numeric address form"
            ) from None
        _reject_undeliverable_literal(address)
        return address
    if re.fullmatch(r"[0-9a-fA-FxX.]+", host) and any(character.isdigit() for character in host):
        # Hex/octal-style numeric hosts ("0x7f000001" and friends) are
        # obfuscated address syntax that resolvers may reinterpret; fail closed.
        raise WebhookDestinationError(
            "the webhook destination host is an ambiguous numeric address form"
        )
    if labels[-1].isdigit():
        # A purely numeric final label is classic ambiguous IPv4 shorthand
        # ("1.2.3", "10.1" style); never let the resolver reinterpret it.
        raise WebhookDestinationError(
            "the webhook destination host is an ambiguous numeric address form"
        )
    return None


class WebhookDestination:
    """One validated outbound webhook destination.

    The exact accepted URL value is preserved verbatim — including path and
    query — as the routing destination. The holder's ``repr``/``str`` are
    redacted so the URL has no representation path into logs, errors or
    telemetry. A literal destination carries its parsed public address so
    the transport can dial it without any resolution step.
    """

    __slots__ = ("_hostname", "_literal_address", "_port", "_request_path", "_url")

    def __init__(
        self,
        *,
        url: str,
        hostname: str,
        port: int,
        request_path: str,
        literal_address: ipaddress.IPv4Address | ipaddress.IPv6Address | None,
    ) -> None:
        self._url = url
        self._hostname = hostname
        self._port = port
        self._request_path = request_path
        self._literal_address = literal_address

    def value(self) -> str:
        """Return the exact accepted destination URL, verbatim."""
        return self._url

    def hostname(self) -> str:
        """Return the validated destination hostname (DNS name or address literal)."""
        return self._hostname

    def port(self) -> int:
        """Return the destination port; the HTTPS default is 443."""
        return self._port

    def request_path(self) -> str:
        """Return the request path with any query component, preserved verbatim."""
        return self._request_path

    def literal_address(self) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
        """Return the parsed public address for address-literal destinations."""
        return self._literal_address

    def __repr__(self) -> str:
        return "WebhookDestination(<redacted>)"

    def __str__(self) -> str:
        return repr(self)


def parse_webhook_destination_url(value: object) -> WebhookDestination:
    """Validate one MCP webhook callback destination URL.

    The value must be a non-empty string carrying no whitespace or control
    characters and parsing as an unambiguous absolute ``https://`` URL with
    a supported host form (DNS name, strict dotted-quad IPv4 literal, or
    bracketed IPv6 public literal), a valid port, no userinfo and no
    fragment. The returned :class:`WebhookDestination` preserves the exact
    accepted value (path and query included); no normalization or rewriting.
    """
    if not isinstance(value, str):
        raise WebhookDestinationError("a webhook destination must be a string")
    if not value or any(
        character.isspace() or ord(character) < 0x20 or ord(character) == 0x7F
        for character in value
    ):
        raise WebhookDestinationError(
            "a webhook destination must be a non-empty URL without whitespace or control characters"
        )
    try:
        split = urlsplit(value)
    except ValueError:
        raise WebhookDestinationError("the webhook destination is not a parseable URL") from None
    if split.scheme.lower() != "https":
        raise WebhookDestinationError(
            "the webhook destination scheme is unsupported;"
            " only https:// destinations are supported"
        )
    try:
        # Deliberate validation read: urlsplit raises for a malformed or
        # out-of-range port.
        _ = split.port
    except ValueError:
        raise WebhookDestinationError(
            "the webhook destination port is malformed or out of range"
        ) from None
    if "@" in split.netloc:
        raise WebhookDestinationError(
            "the webhook destination must not embed credentials in userinfo"
        )
    host = split.hostname
    if not host:
        raise WebhookDestinationError("the webhook destination must include an explicit host")
    literal_address = _validate_destination_host(host)
    if split.fragment:
        raise WebhookDestinationError("the webhook destination must not carry a fragment component")
    path = split.path or "/"
    if not path.startswith("/"):
        raise WebhookDestinationError("the webhook destination must include a valid request path")
    request_path = path if not split.query else f"{path}?{split.query}"
    return WebhookDestination(
        url=value,
        hostname=host,
        port=split.port if split.port is not None else 443,
        request_path=request_path,
        literal_address=literal_address,
    )
