"""Deterministic tests for the bounded resolver and address policy (issue #551).

Covers the production resolution path (the exact standard-library
getaddrinfo shape), admission retention across repeated abandoned
resolutions (no unbounded queued or active work), and the explicit public
global-unicast delivery policy over the prohibited address classes.
"""

from __future__ import annotations

import ipaddress
import socket
import threading

import pytest

from openorc.adapters.mcp_webhooks import resolution


def test_the_production_resolution_path_resolves_a_real_hostname() -> None:
    resolver = resolution.BoundedHostResolver()
    try:
        answers = resolver.resolve("localhost", 5.0)
    finally:
        resolver.shutdown()

    assert "127.0.0.1" in answers or "::1" in answers


def test_the_default_getaddrinfo_call_requests_both_families_for_tcp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[object, ...]] = []

    def scripted_getaddrinfo(
        host: str, port: int, family: int, type: int, proto: int = 0, flags: int = 0
    ) -> list[tuple[object, ...]]:
        calls.append((host, port, family, type))
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 0))]

    monkeypatch.setattr(socket, "getaddrinfo", scripted_getaddrinfo)
    resolver = resolution.BoundedHostResolver()
    try:
        answers = resolver.resolve("receiver.example.com", 5.0)
    finally:
        resolver.shutdown()

    assert answers == ["93.184.216.34"]
    # port=0, family=AF_UNSPEC(0), type=SOCK_STREAM — the address family
    # slot never receives the socket type (the remediated production bug).
    assert calls == [("receiver.example.com", 0, 0, socket.SOCK_STREAM)]


def test_repeated_abandoned_resolutions_do_not_accumulate_work() -> None:
    gate = threading.Event()
    invocations: list[str] = []

    def gated_getaddrinfo(host: str, port: int, family: int, type: int) -> list[tuple[object, ...]]:
        invocations.append(host)
        gate.wait(timeout=10.0)
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 0))]

    resolver = resolution.BoundedHostResolver(resolve_call=gated_getaddrinfo, max_concurrent=1)
    try:
        # The first attempt holds the single slot; the abandoned wait must
        # NOT release admission, so every later timed-out attempt is
        # refused without submitting additional resolution work.
        for _ in range(5):
            with pytest.raises(resolution.WebhookResolutionTimeout):
                resolver.resolve("receiver.example.com", 0.15)

        assert len(invocations) == 1

        # Once the resolution completes, admission returns and the
        # answer set is delivered.
        gate.set()
        assert resolver.resolve("receiver.example.com", 5.0) == ["93.184.216.34"]
        assert len(invocations) == 2
    finally:
        resolver.shutdown()


@pytest.mark.parametrize(
    ("literal", "deliverable"),
    [
        ("93.184.216.34", True),
        ("2606:4700:4700::1111", True),
        ("127.0.0.1", False),
        ("10.0.0.5", False),
        ("172.16.0.1", False),
        ("192.168.1.1", False),
        ("169.254.1.1", False),
        ("0.0.0.0", False),
        ("240.0.0.1", False),
        ("239.1.2.3", False),
        ("224.0.0.1", False),
        ("192.0.2.1", False),
        ("::1", False),
        ("fe80::1", False),
        ("fc00::1", False),
        ("ff02::1", False),
        ("ff0e::1", False),
        ("fec0::1", False),
        ("2002:c0a8:101::1", False),
        ("2001:0:1234::1", False),
        ("::ffff:10.0.0.5", False),
        ("::1.2.3.4", False),
    ],
)
def test_the_public_delivery_policy_rejects_prohibited_classes(
    literal: str, deliverable: bool
) -> None:
    assert resolution.address_is_deliverable(ipaddress.ip_address(literal)) is deliverable


def test_a_scoped_ipv6_representation_fails_closed_even_when_globally_addressed() -> None:
    address = ipaddress.IPv6Address("2606:4700:4700::1111%eth0")

    assert address.scope_id == "eth0"
    assert resolution.address_is_deliverable(address) is False


def test_policy_failures_reject_the_whole_resolution_answer_set() -> None:
    with pytest.raises(resolution.WebhookDestinationAddressError):
        resolution.deliverable_addresses(["2606:4700:4700::1111", "fec0::1"])
    with pytest.raises(resolution.WebhookDestinationAddressError):
        resolution.deliverable_addresses(["ff0e::1"])
    with pytest.raises(resolution.WebhookDestinationAddressError):
        resolution.deliverable_addresses(["224.0.0.1"])
