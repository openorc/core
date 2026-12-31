"""Deterministic tests for the bounded challenge-attempt limiter (issue #551).

Covers the per-host window cap, the bounded registry with capacity-bound
eviction, the overall concurrency bound, refusal safety (no destination
value in errors) and window expiry.
"""

from __future__ import annotations

import time as time_module
from unittest.mock import patch

import pytest

from openorc.adapters.mcp_webhooks import (
    DEFAULT_WINDOW_ATTEMPTS,
    ChallengeAttemptLimiter,
    ChallengeAttemptLimitExceeded,
)


def _limiter(**overrides: object) -> ChallengeAttemptLimiter:
    defaults: dict[str, object] = {
        "window_attempts": 3,
        "window_seconds": 60.0,
        "max_registered_hosts": 4,
        "max_concurrency": 2,
    }
    defaults.update(overrides)
    return ChallengeAttemptLimiter(**defaults)  # type: ignore[arg-type]


def test_the_production_default_admits_twenty_same_host_attempts() -> None:
    """The default allowance admits an ordinary multi-subscription
    registration batch within one window (issue #614) and refuses the next
    attempt safely."""
    limiter = ChallengeAttemptLimiter()

    for _ in range(DEFAULT_WINDOW_ATTEMPTS):
        with limiter.attempt("receiver.example.com"):
            pass

    assert DEFAULT_WINDOW_ATTEMPTS == 20

    with (
        pytest.raises(ChallengeAttemptLimitExceeded) as exc_info,
        limiter.attempt("receiver.example.com"),
    ):
        pass

    assert "receiver.example.com" not in str(exc_info.value)


def test_attempts_within_the_window_are_admitted() -> None:
    limiter = _limiter()

    for _ in range(3):
        with limiter.attempt("receiver.example.com"):
            pass


def test_the_window_cap_refuses_further_attempts_safely() -> None:
    limiter = _limiter()

    for _ in range(3):
        with limiter.attempt("receiver.example.com"):
            pass

    with (
        pytest.raises(ChallengeAttemptLimitExceeded) as exc_info,
        limiter.attempt("receiver.example.com"),
    ):
        pass

    assert "receiver.example.com" not in str(exc_info.value)


def test_a_fresh_host_is_admitted_after_another_host_is_exhausted() -> None:
    limiter = _limiter()

    for _ in range(3):
        with limiter.attempt("first.example.com"):
            pass

    with limiter.attempt("second.example.com"):
        pass


def test_the_registry_is_capacity_bounded() -> None:
    limiter = _limiter()

    for index in range(4):
        with limiter.attempt(f"host-{index}.example.com"):
            pass

    assert limiter.registered_host_count() == 4

    with (
        pytest.raises(ChallengeAttemptLimitExceeded) as exc_info,
        limiter.attempt("host-4.example.com"),
    ):
        pass

    assert "host-4.example.com" not in str(exc_info.value)
    assert limiter.registered_host_count() == 4


def test_window_expiry_admits_the_host_again() -> None:
    limiter = _limiter(window_seconds=60.0)

    for _ in range(3):
        with limiter.attempt("receiver.example.com"):
            pass

    real_monotonic = time_module.monotonic
    with (
        patch.object(time_module, "monotonic", lambda: real_monotonic() + 120.0),
        limiter.attempt("receiver.example.com"),
    ):
        pass


def test_the_overall_concurrency_bound_is_enforced() -> None:
    limiter = _limiter(max_concurrency=1)

    with (
        limiter.attempt("a.example.com"),
        pytest.raises(ChallengeAttemptLimitExceeded),
        limiter.attempt("b.example.com"),
    ):
        pass


def test_an_empty_or_non_string_key_is_refused() -> None:
    limiter = _limiter()

    with pytest.raises(ValueError), limiter.attempt(""):
        pass
