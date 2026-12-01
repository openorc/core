"""Verified representative native Cline fixtures shared by Python tests (issue #443).

The fixture data in ``packages/cline-sdk-bridge/tests/contract/native-fixtures.json``
is owned by the bridge's typed contract checks (``tests/contract/native-fixtures.ts``,
type-checked by ``tsconfig.contract.json``): every fixture there is typed against
the installed pinned ``@cline/sdk`` 0.2.1 public declarations, the bridge contract
test keeps the committed JSON export byte-for-byte in sync with those typed
fixtures, and ``npm run typecheck`` plus the vitest suite fail on any incompatible
drift. Python tests consume this module instead of restating native shapes
independently, eliminating the divergent-assumption failure mode remediated in
issue #419.

Only verified representative native shapes live here. Malformed/defensive inputs
stay local to the tests that need them. Opaque surfaces without public types
(``run.enqueue``/``run.list``/``session.resume`` replies, Hub event envelope
payloads) have no fixture in the export; their shapes are grounded in
pinned-source and qualification evidence (see
``packages/cline-sdk-bridge/QUALIFICATION-0-2-1.md``).
"""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

_FIXTURES_PATH = (
    Path(__file__).resolve().parents[2]
    / "packages"
    / "cline-sdk-bridge"
    / "tests"
    / "contract"
    / "native-fixtures.json"
)


@lru_cache(maxsize=1)
def _fixtures() -> dict[str, Any]:
    """Load the bridge contract export once per test session."""
    return json.loads(_FIXTURES_PATH.read_text(encoding="utf-8"))


def _copy(value: Any) -> Any:
    """Return an independent deep copy so tests never share mutable state."""
    return json.loads(json.dumps(value))


def native_conversation_messages() -> list[dict[str, Any]]:
    """Verified ``read_messages`` / ``MessageWithMetadata`` records covering the
    declared content variants the conversation projection consumes (string
    content, joined text blocks, unconsumed tool blocks, blank content, and the
    declared optional metadata fields)."""
    return _copy(_fixtures()["conversationMessages"])


def native_send_result() -> dict[str, Any]:
    """The verified pinned successful ``AgentResult`` (``finishReason:
    "completed"``, every declared required field present)."""
    return _copy(_fixtures()["sendResult"])


def native_aborted_send_result() -> dict[str, Any]:
    """The verified pinned non-success ``AgentResult`` carrying the declared
    ``aborted`` interruption finish reason (``SDK_INTERRUPTED_FINISH_REASON``)."""
    return _copy(_fixtures()["abortedSendResult"])


def native_session_record() -> dict[str, Any]:
    """The verified pinned session record (``get`` reply) in the declared
    ``SessionStatus``/``SessionSource`` vocabulary."""
    return _copy(_fixtures()["sessionRecord"])


def native_usage_summary() -> dict[str, Any]:
    """The verified pinned accumulated-usage summary with both declared scopes
    and every declared ``SessionAccumulatedUsage`` field."""
    return _copy(_fixtures()["usageSummary"])


def native_agent_usage_event() -> dict[str, Any]:
    """The verified pinned ``agent_event`` usage event with the per-turn
    figures and accumulated totals the activity projection consumes."""
    return _copy(_fixtures()["agentUsageEvent"])
