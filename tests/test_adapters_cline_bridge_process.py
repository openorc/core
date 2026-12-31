"""Deterministic tests for the bridge-process ClineSdkBackend (issue #73).

The concrete D4 backend (``src/openorc/adapters/cline/bridge_process.py``)
is exercised through a scripted Python child that speaks the same fixed
newline-delimited JSON-RPC 2.0 contract as D3's bridge, plus one small real
Python-to-Node seam test over D3's ``tests/spawn-harness.mjs``. No remote
Hub, model inference, Supabase, Valkey, or database is involved anywhere;
the seam test runs only when ``node`` and the built bridge ``dist/`` are
available, and with ``OPENORC_BRIDGE_SEAM_REQUIRED=1`` (set by CI's
``python-checks`` job, which builds the bridge first) a missing
prerequisite is a hard failure instead of a silent skip.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import shutil
import sys
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from openorc.adapters.agent_runtime.errors import AgentRuntimeDeliveryUncertainError
from openorc.adapters.cline import (
    ClineBackendUncertainOutcomeError,
    ClineBridgeProcessBackend,
    ClineBridgeProtocolError,
    ClineConstructionMode,
    ClineHubEvent,
    ClineProvider,
    ClineProviderModel,
    ClineRemoteAttachmentRejectedError,
    ClineRemoteAttachmentUnavailableError,
    ClineRemoteConfig,
    ClineResumeRequest,
    ClineResumeResult,
    ClineRunAdmission,
    ClineSdkBackend,
    ClineSdkOperationRejectedError,
    ClineSessionEvent,
    ClineSessionNotFoundError,
    ClineStartRequest,
    ClineStartResult,
)
from openorc.adapters.cline.bridge_process import (
    _BridgeAttachment,
    _default_entrypoint_path,
    _SubscriptionEntry,
)
from openorc.adapters.cline.classification import classify_backend_failure
from openorc.observability import (
    admission_diagnostic_context,
    admission_diagnostic_context_snapshot,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]
_BRIDGE_PACKAGE = _REPO_ROOT / "packages" / "cline-sdk-bridge"
_SPAWN_HARNESS = _BRIDGE_PACKAGE / "tests" / "spawn-harness.mjs"
_BUILT_BRIDGE_CORE = _BRIDGE_PACKAGE / "dist" / "bridge.js"

_SEAM_REQUIRED_ENV = "OPENORC_BRIDGE_SEAM_REQUIRED"
_FAKE_SCRIPT_ENV = "OPENORC_BRIDGE_FAKE_SCRIPT"
_FAKE_RECORD_ENV = "OPENORC_BRIDGE_FAKE_RECORD"


def test_bridge_queue_overflow_marks_loss_without_blocking_or_changing_delivery() -> None:
    attachment = _bare_attachment(presentation_bound=1)
    delivered: list[ClineSessionEvent] = []
    entry = _SubscriptionEntry("sub", "session", delivered.append)
    event = ClineSessionEvent("session", "status", {"status": "running"})
    attachment.offer_event(entry, event)
    attachment.offer_event(entry, event)
    assert entry.lost.is_set()
    queued_entry, queued_event = attachment._dispatch_queue.get_nowait()
    queued_entry.listener(queued_event)
    assert delivered == [event]
    # Presentation overflow never touches the independent operational FIFO.
    assert attachment._operational_queue.empty()


def _bare_attachment(*, presentation_bound: int = 1) -> _BridgeAttachment:
    """A bare attachment with only the two dispatch queues and closing flag."""
    attachment = object.__new__(_BridgeAttachment)
    attachment._dispatch_queue = queue.Queue(maxsize=presentation_bound)
    attachment._operational_queue = queue.Queue()
    attachment._closing = threading.Event()
    return attachment


def test_allowlisted_events_route_to_their_dispatch_path_and_survive() -> None:
    attachment = _bare_attachment(presentation_bound=8)
    operational: list[ClineHubEvent | ClineSessionEvent] = []
    presentation: list[ClineHubEvent | ClineSessionEvent] = []
    operational_entry = _SubscriptionEntry("sub-op", None, operational.append)
    presentation_entry = _SubscriptionEntry("sub-p", None, presentation.append)

    # Hub: mandatory start/terminal evidence and the presentation heartbeat.
    start = ClineHubEvent("sess-1", "run.started", 1, {"requestId": "hub-run-1"})
    terminal = ClineHubEvent(
        "sess-1", "run.completed", 9, {"reason": "finished", "result": {"text": "done"}}
    )
    heartbeat = ClineHubEvent("sess-1", "run.heartbeat", 4, {"requestId": "hub-run-1"})
    attachment.offer_event(operational_entry, start)
    attachment.offer_event(operational_entry, terminal)
    attachment.offer_event(operational_entry, heartbeat)

    # Session: the qualifying usage signal and presentation-only activity.
    usage = ClineSessionEvent(
        "sess-1", "agent_event", {"event": {"type": "usage", "inputTokens": 5}}
    )
    tool_end = ClineSessionEvent(
        "sess-1",
        "agent_event",
        {"event": {"type": "content_end", "contentType": "tool", "toolName": "read_file"}},
    )
    commentary = ClineSessionEvent(
        "sess-1",
        "agent_event",
        {"event": {"type": "content_end", "contentType": "text", "text": "working"}},
    )
    thinking = ClineSessionEvent(
        "sess-1", "agent_event", {"event": {"type": "content_start", "contentType": "reasoning"}}
    )
    status = ClineSessionEvent("sess-1", "status", {"status": "running"})
    attachment.offer_event(operational_entry, usage)
    for item in (tool_end, commentary, thinking, status):
        attachment.offer_event(presentation_entry, item)

    queued_operational = []
    while not attachment._operational_queue.empty():
        queued_entry, queued_event = attachment._operational_queue.get_nowait()
        queued_operational.append((queued_entry.subscription_id, queued_event.kind))
    assert queued_operational == [
        ("sub-op", "run.started"),
        ("sub-op", "run.completed"),
        ("sub-op", "agent_event"),
    ]
    queued_presentation = []
    while not attachment._dispatch_queue.empty():
        queued_entry, queued_event = attachment._dispatch_queue.get_nowait()
        queued_presentation.append((queued_entry.subscription_id, queued_event.kind))
    assert queued_presentation == [
        ("sub-op", "run.heartbeat"),
        ("sub-p", "agent_event"),
        ("sub-p", "agent_event"),
        ("sub-p", "agent_event"),
        ("sub-p", "status"),
    ]
    assert not operational_entry.lost.is_set()
    assert not presentation_entry.lost.is_set()


def test_unsupported_events_never_reach_either_dispatch_queue() -> None:
    attachment = _bare_attachment(presentation_bound=8)
    delivered: list[ClineHubEvent | ClineSessionEvent] = []
    entry = _SubscriptionEntry("sub", None, delivered.append)

    unsupported = [
        # Raw assistant/reasoning streaming deltas and unqualified kinds.
        ClineSessionEvent("sess-1", "chunk", {"text": "delta"}),
        ClineSessionEvent("sess-1", "team_event", {"x": 1}),
        # Unqualified and malformed nested agent events.
        ClineSessionEvent("sess-1", "agent_event", {"event": {"type": "teammate_status"}}),
        ClineSessionEvent("sess-1", "agent_event", {"event": "not-an-object"}),
        # Streaming text/reasoning updates are raw deltas, never supported.
        ClineSessionEvent(
            "sess-1", "agent_event", {"event": {"type": "content_update", "contentType": "text"}}
        ),
        ClineSessionEvent(
            "sess-1",
            "agent_event",
            {"event": {"type": "content_update", "contentType": "reasoning"}},
        ),
        # Unqualified content types for the content kinds.
        ClineSessionEvent(
            "sess-1", "agent_event", {"event": {"type": "content_start", "contentType": "text"}}
        ),
        ClineSessionEvent(
            "sess-1", "agent_event", {"event": {"type": "content_end", "contentType": "media"}}
        ),
        # Hub kinds outside the closed allowlist.
        ClineHubEvent("sess-1", "usage.updated", 2, {"tokens": 5}),
        ClineHubEvent("sess-1", "assistant.delta", 3, {"text": "delta"}),
        ClineHubEvent(None, "run.queued", 4, {}),
    ]
    for item in unsupported:
        attachment.offer_event(entry, item)

    assert delivered == []
    assert attachment._dispatch_queue.empty()
    assert attachment._operational_queue.empty()
    assert not entry.lost.is_set()


def test_presentation_saturation_cannot_block_or_drop_operational_evidence() -> None:
    attachment = _bare_attachment(presentation_bound=1)
    delivered_a: list[ClineHubEvent] = []
    delivered_b: list[ClineHubEvent] = []
    release_a = threading.Event()
    a_parked = threading.Event()

    def parked_listener(event: ClineHubEvent) -> None:
        a_parked.set()
        assert release_a.wait(10.0)
        delivered_a.append(event)

    entry_a = _SubscriptionEntry("sub-a", None, parked_listener)
    entry_b = _SubscriptionEntry("sub-b", None, delivered_b.append)

    operational_worker = threading.Thread(
        target=attachment._operational_dispatcher_loop, daemon=True
    )
    presentation_worker = threading.Thread(target=attachment._dispatcher_loop, daemon=True)
    operational_worker.start()
    try:
        # Park the operational handler behind session A's start evidence.
        start_a = ClineHubEvent("sess-a", "run.started", 1, {"requestId": "run-a"})
        attachment.offer_event(entry_a, start_a)
        assert a_parked.wait(10.0)

        # Saturate session B's independent presentation queue BEFORE its
        # dispatcher starts, so saturation is deterministic: honest optional
        # loss only, flagged on the presentation subscription, with exactly
        # one of the four events queued for later delivery.
        status_b = ClineSessionEvent("sess-b", "status", {"status": "running"})
        for _ in range(4):
            attachment.offer_event(entry_b, status_b)
        assert entry_b.lost.is_set()
        presentation_worker.start()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and len(delivered_b) < 1:
            time.sleep(0.01)
        assert delivered_b == [status_b]

        # Deliver B's ordered operational evidence while A is still parked:
        # it must queue behind the parked handler, never be dropped.
        start_b = ClineHubEvent("sess-b", "run.started", 2, {"requestId": "run-b"})
        terminal_b = ClineHubEvent(
            "sess-b", "run.completed", 3, {"reason": "finished", "result": {"text": "done"}}
        )
        attachment.offer_event(entry_b, start_b)
        attachment.offer_event(entry_b, terminal_b)
        time.sleep(0.1)
        assert delivered_b == [status_b]

        release_a.set()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and len(delivered_b) < 3:
            time.sleep(0.01)
        # Releasing A lets B's ordered operational events reach the correct
        # listener in their native order, after the surviving presentation
        # event — no silent loss anywhere.
        assert delivered_b == [status_b, start_b, terminal_b]
        assert delivered_a == [start_a]
        assert terminal_b.payload["result"] == {"text": "done"}
    finally:
        release_a.set()
        attachment._closing.set()
        operational_worker.join(5.0)
        presentation_worker.join(5.0)


def test_usage_signal_is_delivered_when_the_presentation_queue_is_saturated() -> None:
    attachment = _bare_attachment(presentation_bound=1)
    operational: list[ClineSessionEvent] = []
    entry = _SubscriptionEntry("sub", None, operational.append)

    status = ClineSessionEvent("sess-1", "status", {"status": "running"})
    attachment.offer_event(entry, status)
    attachment.offer_event(entry, status)
    assert entry.lost.is_set()  # presentation overflow only

    # The qualifying usage/accounting signal rides the independent
    # operational FIFO: presentation overflow cannot prevent accounting.
    usage = ClineSessionEvent(
        "sess-1", "agent_event", {"event": {"type": "usage", "inputTokens": 5}}
    )
    attachment.offer_event(entry, usage)
    assert not attachment._operational_queue.empty()
    queued_entry, queued_event = attachment._operational_queue.get_nowait()
    assert queued_entry is entry
    assert queued_event == usage


def test_operational_dispatch_failure_is_reported_not_swallowed(
    caplog: pytest.LogCaptureFixture,
) -> None:
    attachment = _bare_attachment()
    delivered: list[ClineHubEvent] = []
    attempts = {"count": 0}

    def failing_then_working(event: ClineHubEvent) -> None:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise ValueError("operational handler exploded")
        delivered.append(event)

    entry = _SubscriptionEntry("sub", None, failing_then_working)
    start = ClineHubEvent("sess-1", "run.started", 1, {"requestId": "run-1"})
    terminal = ClineHubEvent(
        "sess-1", "run.completed", 2, {"reason": "finished", "result": {"text": "done"}}
    )
    attachment.offer_event(entry, start)
    attachment.offer_event(entry, terminal)

    worker = threading.Thread(target=attachment._operational_dispatcher_loop, daemon=True)
    with caplog.at_level(logging.WARNING, logger="openorc.adapters.cline.bridge_process"):
        worker.start()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline and len(delivered) < 1:
            time.sleep(0.01)
    attachment._closing.set()
    worker.join(5.0)

    # The failed delivery is reported through the existing safe observation
    # diagnostics — distinctly, type-only, without payload content — and the
    # subscription is marked lost. The dispatcher survives and the next
    # operational event is still delivered in order.
    assert attempts["count"] == 2
    assert delivered == [terminal]
    assert entry.lost.is_set()
    operational_records = [r for r in caplog.records if "operational" in r.getMessage()]
    assert any("ValueError" in r.getMessage() for r in operational_records)
    assert all("run.completed" not in r.getMessage() for r in caplog.records)
    assert all("finished" not in r.getMessage() for r in caplog.records)


def test_presentation_overflow_emits_no_operational_dispatch_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    attachment = _bare_attachment(presentation_bound=1)
    entry = _SubscriptionEntry("sub", None, lambda event: None)
    status = ClineSessionEvent("sess-1", "status", {"status": "running"})
    attachment.offer_event(entry, status)
    attachment.offer_event(entry, status)
    assert entry.lost.is_set()
    with caplog.at_level(logging.WARNING, logger="openorc.adapters.cline.bridge_process"):
        attachment.offer_event(entry, status)
    assert not [r for r in caplog.records if "operational" in r.getMessage()]


# Scripted JSON-RPC child standing in for the D3 bridge process. It mirrors
# the fixed wire contract (method surface, error envelope, `cline.event`
# notifications) so the backend's transport, correlation, event dispatch,
# and failure classification are exercised deterministically without Node.
# Scenario script keys: `outcomes` (per-method FIFO of {ok|error|delay_ms|
# crash|garbage|malformed}), `events` (after_subscribe-keyed notifications),
# `sentinel` (sensitive-text marker inside the harmless error message).
_FAKE_BRIDGE_CHILD_SOURCE = '''
"""Scripted JSON-RPC child used only by the bridge-process backend tests."""
import json
import os
import sys
import threading
import time

with open(os.environ["OPENORC_BRIDGE_FAKE_SCRIPT"], "r", encoding="utf-8") as handle:
    script = json.load(handle)
record_path = os.environ.get("OPENORC_BRIDGE_FAKE_RECORD")
write_lock = threading.Lock()


def record(call):
    if not record_path:
        return
    with write_lock, open(record_path, "a", encoding="utf-8") as handle:
        handle.write(json.dumps(call) + "\\n")


def write_frame(frame):
    with write_lock:
        sys.stdout.write(json.dumps(frame) + "\\n")
        sys.stdout.flush()


def write_raw(text):
    with write_lock:
        sys.stdout.write(text + "\\n")
        sys.stdout.flush()


queues = {name: list(items) for name, items in script.get("outcomes", {}).items()}


def next_outcome(method):
    items = queues.get(method)
    if not items:
        return None
    return items.pop(0)


sessions = {}
counters = {"session": 0, "subscription": 0, "hub_subscription": 0, "run": 0}
subscriptions = []
hub_subscriptions = []
NOT_FOUND = {"error": {"kind": "session_not_found"}}


def respond(request_id, *, result=None, error=None):
    frame = {"jsonrpc": "2.0", "id": request_id}
    if error is not None:
        message = "cline sdk backend operation failed"
        if script.get("sentinel"):
            message += " SECRET-SENTINEL"
        frame["error"] = {"code": -32000, "message": message, "data": error}
    else:
        frame["result"] = result
    write_frame(frame)


def session_value(session_id, value):
    if session_id in sessions:
        return value
    return NOT_FOUND


def deliver(entry, event):
    if not entry["active"]:
        return
    if entry["filter"] is not None and entry["filter"] != event["session_id"]:
        return
    write_frame({
        "jsonrpc": "2.0",
        "method": "cline.event",
        "params": {
            "subscription_id": entry["id"],
            "session_id": event["session_id"],
            "kind": event["kind"],
            "payload": event["payload"],
        },
    })


def broadcast(event):
    for entry in list(subscriptions):
        deliver(entry, event)


def deliver_hub(entry, envelope):
    if not entry["active"]:
        return
    event_session = envelope.get("session_id")
    if entry["filter"] is not None and (event_session is None or entry["filter"] != event_session):
        return
    write_frame({
        "jsonrpc": "2.0",
        "method": "cline.hub_event",
        "params": {
            "subscription_id": entry["id"],
            "session_id": event_session,
            "kind": envelope["kind"],
            "sequence": envelope.get("sequence"),
            "payload": envelope["payload"],
        },
    })


def broadcast_hub(envelope):
    for entry in list(hub_subscriptions):
        deliver_hub(entry, envelope)


def apply(method, request_id, fallback):
    outcome = next_outcome(method)
    if outcome is None:
        value = fallback()
    else:
        if outcome.get("delay_ms"):
            time.sleep(outcome["delay_ms"] / 1000.0)
        if outcome.get("crash"):
            sys.stdout.flush()
            os._exit(101)
        if outcome.get("garbage"):
            write_raw(outcome["garbage"])
        if outcome.get("malformed"):
            # A well-delimited but malformed matched response carrying the
            # exact request id: both result and error, or neither field.
            frame = {"jsonrpc": "2.0", "id": request_id}
            if outcome["malformed"] == "both":
                frame["result"] = {"claimed": "result"}
                frame["error"] = {
                    "code": -32000,
                    "message": "cline sdk backend operation failed",
                    "data": {"kind": "uncertain_outcome"},
                }
            write_frame(frame)
            return
        if "error" in outcome:
            respond(request_id, error=outcome["error"])
            return
        value = outcome.get("ok")
    if isinstance(value, dict) and "error" in value:
        respond(request_id, error=value["error"])
    else:
        respond(request_id, result=value)

def handle(method, params, request_id):
    if method == "connect":
        record({"method": "connect", "args": params})
        apply(method, request_id, lambda: None)
        return
    if method == "start":
        record({"method": "start", "args": params})

        def start_fallback():
            counters["session"] += 1
            session_id = "cline-session-%d" % counters["session"]
            sessions[session_id] = []
            return {"session_id": session_id, "result": None}

        apply(method, request_id, start_fallback)
        return
    if method == "resume":
        record({"method": "resume", "args": params})

        def resume_fallback():
            session_id = params.get("session_id")
            if session_id not in sessions:
                return NOT_FOUND
            return {"session_id": session_id}

        apply(method, request_id, resume_fallback)
        return
    if method == "send":
        record({"method": "send", "args": params})
        apply(method, request_id, lambda: session_value(params["session_id"], None))
        return
    if method == "enqueue":
        record({"method": "enqueue", "args": params})

        def enqueue_fallback():
            if params.get("session_id") not in sessions:
                return NOT_FOUND
            counters["run"] += 1
            return {
                "run_id": "hub-run-%d" % counters["run"],
                "accepted_at": 1794712612934 + counters["run"],
                "queue_position": 0,
            }

        apply(method, request_id, enqueue_fallback)
        return
    if method == "stop":
        record({"method": "stop", "args": params})
        apply(method, request_id, lambda: session_value(params["session_id"], None))
        return
    if method == "abort":
        record({"method": "abort", "args": params})
        apply(method, request_id, lambda: session_value(params["session_id"], None))
        return
    if method == "get":
        record({"method": "get", "args": params})
        apply(method, request_id, lambda: session_value(params["session_id"], None))
        return
    if method == "read_messages":
        record({"method": "read_messages", "args": params})
        fallback_messages = sessions.get(params["session_id"], [])
        apply(method, request_id, lambda: session_value(params["session_id"], fallback_messages))
        return
    if method == "list_history":
        record({"method": "list_history", "args": params})
        apply(method, request_id, lambda: [])
        return
    if method == "list_runs":
        record({"method": "list_runs", "args": params})
        apply(method, request_id, lambda: [])
        return
    if method == "list_providers":
        record({"method": "list_providers", "args": params})
        apply(method, request_id, lambda: {"providers": []})
        return
    if method == "list_provider_models":
        record({"method": "list_provider_models", "args": params})
        apply(
            method,
            request_id,
            lambda: {"providerId": params.get("provider_id"), "models": []},
        )
        return
    if method == "get_accumulated_usage":
        record({"method": "get_accumulated_usage", "args": params})
        apply(method, request_id, lambda: session_value(params["session_id"], None))
        return
    if method == "subscribe":
        record({"method": "subscribe", "args": params})
        counters["subscription"] += 1
        subscription_id = "sub-%d" % counters["subscription"]
        entry = {"id": subscription_id, "filter": params.get("session_id"), "active": True}
        subscriptions.append(entry)
        # D3 harness semantics: a scripted event fires at the SDK level and
        # is delivered to every active matching subscription, each through
        # its own bridge subscription ID.
        for event in script.get("events", []):
            if event.get("after_subscribe") != counters["subscription"]:
                continue
            delay = (event.get("delay_ms") or 10) / 1000.0
            timer = threading.Timer(delay, broadcast, args=(event,))
            timer.daemon = True
            timer.start()
        respond(request_id, result={"subscription_id": subscription_id})
        return
    if method == "subscribe_hub":
        record({"method": "subscribe_hub", "args": params})
        counters["hub_subscription"] += 1
        subscription_id = "hub-sub-%d" % counters["hub_subscription"]
        hub_subscriptions.append(
            {"id": subscription_id, "filter": params.get("session_id"), "active": True}
        )
        for hub_event in script.get("hub_events", []):
            if hub_event.get("after_subscribe_hub") != counters["hub_subscription"]:
                continue
            delay = (hub_event.get("delay_ms") or 10) / 1000.0
            timer = threading.Timer(delay, broadcast_hub, args=(hub_event["envelope"],))
            timer.daemon = True
            timer.start()
        respond(request_id, result={"subscription_id": subscription_id})
        return
    if method == "unsubscribe":
        record({"method": "unsubscribe", "args": params})
        for entry in subscriptions:
            if entry["id"] == params.get("subscription_id"):
                entry["active"] = False
        respond(request_id, result=None)
        return
    if method == "dispose":
        record({"method": "dispose", "args": params})
        for entry in subscriptions:
            entry["active"] = False
        for entry in hub_subscriptions:
            entry["active"] = False
        respond(request_id, result=None)
        return
    respond(request_id, error={"kind": "wire_protocol", "reason": "method_not_found"})


for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    request = json.loads(line)
    args = (request["method"], request.get("params") or {}, request["id"])
    worker = threading.Thread(target=handle, args=args)
    worker.daemon = True
    worker.start()
'''


def _scripted_child(
    tmp_path: Path, name: str, script: dict[str, Any]
) -> tuple[list[str], dict[str, str], Path]:
    """Write the scripted child plus its scenario script; return the launch
    command, the child environment, and the call-record path."""
    child = tmp_path / f"{name}-child.py"
    child.write_text(_FAKE_BRIDGE_CHILD_SOURCE, encoding="utf-8")
    script_path = tmp_path / f"{name}-script.json"
    script_path.write_text(json.dumps(script), encoding="utf-8")
    record_path = tmp_path / f"{name}-record.jsonl"
    command = [sys.executable, str(child)]
    child_env = {_FAKE_SCRIPT_ENV: str(script_path), _FAKE_RECORD_ENV: str(record_path)}
    return command, child_env, record_path


def _make_backend(
    command: list[str],
    child_env: dict[str, str],
    *,
    request_timeout: float = 5.0,
    teardown_grace: float = 1.0,
) -> ClineBridgeProcessBackend:
    return ClineBridgeProcessBackend(
        command=command,
        child_env=child_env,
        request_timeout_seconds=request_timeout,
        teardown_grace_seconds=teardown_grace,
    )


def _remote_config() -> ClineRemoteConfig:
    return ClineRemoteConfig(
        endpoint="https://hub.example.test",
        client_identity="openorc-test",
        auth_token="TOKEN-SENTINEL",
        remote_options={"region": "test"},
    )


def _start_request(**overrides: Any) -> ClineStartRequest:
    values: dict[str, Any] = {
        "provider_id": "provider-x",
        "model_id": "model-y",
        "mode": ClineConstructionMode.PLAN,
        "rules": "# Role",
        "system_prompt": "",
        "cwd": "/workspace/producer",
        "workspace_root": "/workspace",
        "enable_tools": True,
        "interactive": False,
        "tool_policies": {"write": {"allowed": True}},
    }
    values.update(overrides)
    return ClineStartRequest(**values)


def _resume_request(session_id: str, **overrides: Any) -> ClineResumeRequest:
    values: dict[str, Any] = {
        "session_id": session_id,
        "provider_id": "provider-x",
        "model_id": "model-y",
        "mode": ClineConstructionMode.ACT,
        "rules": "# Role",
        "system_prompt": "",
        "cwd": "/workspace/producer",
        "workspace_root": "/workspace",
        "enable_tools": True,
        "interactive": False,
        "tool_policies": {"write": {"allowed": True}},
    }
    values.update(overrides)
    return ClineResumeRequest(**values)


def _recorded_calls(record_path: Path) -> list[dict[str, Any]]:
    if not record_path.exists():
        return []
    text = record_path.read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def _wait_until(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.02)
    raise AssertionError("timed out waiting for the expected condition")


def test_backend_satisfies_the_d2_contract() -> None:
    backend = ClineBridgeProcessBackend(command=[sys.executable, "-c", "pass"])
    assert isinstance(backend, ClineSdkBackend)


def test_connect_round_trip_returns_declared_typed_results(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "start": [{"ok": {"session_id": "sess-1", "result": {"turn": 1}}}],
            "send": [{"ok": {"answer": "sdk-native"}}, {"ok": None}],
            "get": [{"ok": {"status": "running"}}],
            "read_messages": [{"ok": []}],
            "list_history": [{"ok": [{"session_id": "sess-1"}]}],
            "get_accumulated_usage": [{"ok": None}],
            "stop": [{}],
            "abort": [{}, {}],
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "trip", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    started = backend.start(_start_request())
    assert started == ClineStartResult(session_id="sess-1", result={"turn": 1})
    assert backend.send("sess-1", "first prompt") == {"answer": "sdk-native"}
    assert backend.send("sess-1", "second prompt") is None
    assert backend.get("sess-1") == {"status": "running"}
    assert backend.read_messages("sess-1") == []
    assert backend.list_history() == [{"session_id": "sess-1"}]
    assert backend.get_accumulated_usage("sess-1") is None
    backend.stop("sess-1")
    backend.abort("sess-1")
    backend.abort("sess-1", reason="owner interrupted")
    backend.dispose()

    calls = _recorded_calls(record_path)
    assert [call["method"] for call in calls] == [
        "connect",
        "start",
        "send",
        "send",
        "get",
        "read_messages",
        "list_history",
        "get_accumulated_usage",
        "stop",
        "abort",
        "abort",
    ]
    assert calls[0]["args"] == {
        "endpoint": "https://hub.example.test",
        "client_identity": "openorc-test",
        "auth_token": "TOKEN-SENTINEL",
        "remote_options": {"region": "test"},
    }
    assert calls[1]["args"] == {
        "provider_id": "provider-x",
        "model_id": "model-y",
        "mode": "plan",
        "rules": "# Role",
        "system_prompt": "",
        "cwd": "/workspace/producer",
        "workspace_root": "/workspace",
        "enable_tools": True,
        "interactive": False,
        "tool_policies": {"write": {"allowed": True}},
    }
    assert calls[2]["args"] == {"session_id": "sess-1", "prompt": "first prompt"}
    assert calls[3]["args"] == {"session_id": "sess-1", "prompt": "second prompt"}
    assert calls[9]["args"] == {"session_id": "sess-1"}  # an absent abort reason stays absent
    assert calls[10]["args"] == {"session_id": "sess-1", "reason": "owner interrupted"}
    assert not any(call["method"] in ("dispose", "unsubscribe") for call in calls)


def test_native_resume_forwards_the_full_bundle_without_any_transcript(tmp_path: Path) -> None:
    messages: list[dict[str, Any]] = [
        {
            "role": "user",
            "parts": [
                {"type": "text", "text": "héllo", "meta": {"nested": [1, 2, {"deep": True}]}}
            ],
        },
        {"role": "assistant", "parts": []},
    ]
    script = {
        "outcomes": {
            "read_messages": [{"ok": messages}],
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "resume", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    started = backend.start(_start_request())
    session_id = started.session_id
    request = _resume_request(session_id)
    assert backend.resume_session(request) == ClineResumeResult(session_id=session_id)
    backend.dispose()

    resumes = [call for call in _recorded_calls(record_path) if call["method"] == "resume"]
    assert len(resumes) == 1
    args = resumes[0]["args"]
    # The complete construction bundle arrives verbatim for the exact session,
    # with no transcript field anywhere on the wire:
    assert args["session_id"] == session_id
    assert args["provider_id"] == "provider-x"
    assert args["model_id"] == "model-y"
    assert args["mode"] == "act"
    assert args["rules"] == "# Role"
    assert args["system_prompt"] == ""
    assert args["cwd"] == "/workspace/producer"
    assert args["workspace_root"] == "/workspace"
    assert args["enable_tools"] is True
    assert args["interactive"] is False
    assert args["tool_policies"] == {"write": {"allowed": True}}
    assert "initial_messages" not in args
    # A pair-only request carries no explicit effort preference on the wire
    # (issue #435): unset stays absent.
    assert "reasoning_effort" not in args


def test_reasoning_effort_rides_the_construction_wire(tmp_path: Path) -> None:
    # The neutral reasoning-effort preference (issue #435) is transported
    # verbatim on the start and resume construction bundles when set; an
    # unset preference stays absent (covered by the full-bundle tests above).
    # A value outside the vocabulary never leaves Python: the typed request
    # validates the neutral vocabulary before dispatch.
    script = {"outcomes": {}}
    command, child_env, record_path = _scripted_child(tmp_path, "effort", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    session_id = backend.start(_start_request(reasoning_effort="high")).session_id
    backend.resume_session(_resume_request(session_id, reasoning_effort="none"))
    backend.dispose()

    calls = _recorded_calls(record_path)
    assert calls[1]["args"]["reasoning_effort"] == "high"
    resumes = [call for call in calls if call["method"] == "resume"]
    assert resumes[0]["args"]["reasoning_effort"] == "none"

    # The typed request rejects an unsupported level before any bridge effect.
    with pytest.raises(ValueError, match="reasoning_effort"):
        _start_request(reasoning_effort="ultra")
    with pytest.raises(ValueError, match="reasoning_effort"):
        _resume_request("sess-x", reasoning_effort=1)


def test_intentional_path_omission_stays_absent_on_the_construction_wire(tmp_path: Path) -> None:
    # The intentional native-workspace selection (issue #455): a paired
    # construction-path omission is conveyed by omitting both `cwd` and
    # `workspace_root` from the start/resume wire payloads — never by
    # transmitting nulls — while every other authorized input rides verbatim.
    script = {"outcomes": {}}
    command, child_env, record_path = _scripted_child(tmp_path, "omission", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    session_id = backend.start(_start_request(cwd=None, workspace_root=None)).session_id
    backend.resume_session(_resume_request(session_id, cwd=None, workspace_root=None))
    backend.dispose()

    calls = _recorded_calls(record_path)
    start_args = calls[1]["args"]
    assert "cwd" not in start_args
    assert "workspace_root" not in start_args
    assert start_args["provider_id"] == "provider-x"
    assert start_args["model_id"] == "model-y"
    resumes = [call for call in calls if call["method"] == "resume"]
    resume_args = resumes[0]["args"]
    assert "cwd" not in resume_args
    assert "workspace_root" not in resume_args

    # A partial pair never leaves Python: the typed request validates the
    # paired working context before dispatch.
    with pytest.raises(ValueError, match="both be supplied or both be None"):
        _start_request(cwd=None)
    with pytest.raises(ValueError, match="both be supplied or both be None"):
        _resume_request("sess-x", workspace_root=None)


def test_independent_calls_progress_during_a_long_send(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "send": [{"delay_ms": 900, "ok": None}],
            "abort": [{"ok": None}],
            "get": [{"ok": {"status": "running"}}],
            "read_messages": [{"ok": []}],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "concurrent", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    send_done = threading.Event()

    def run_send() -> None:
        backend.send("cline-session-1", "long prompt")
        send_done.set()

    worker = threading.Thread(target=run_send)
    worker.start()
    try:
        assert backend.abort("cline-session-1", reason="interrupt") is None
        assert backend.get("cline-session-1") == {"status": "running"}
        assert backend.read_messages("cline-session-1") == []
        assert not send_done.is_set()  # the long send was still in flight
    finally:
        assert send_done.wait(10.0)
        worker.join(10.0)
    backend.dispose()


def test_out_of_order_replies_bind_to_exact_ids(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "get": [{"delay_ms": 400, "ok": {"from": "get"}}],
            "read_messages": [{"delay_ms": 100, "ok": [{"m": 1}]}],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "ordering", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    read_done = threading.Event()
    get_done = threading.Event()
    read_result: list[Any] = []
    get_result: list[Any] = []

    def run_read() -> None:
        read_result.append(backend.read_messages("cline-session-1"))
        read_done.set()

    def run_get() -> None:
        get_result.append(backend.get("cline-session-1"))
        get_done.set()

    get_worker = threading.Thread(target=run_get)
    read_worker = threading.Thread(target=run_read)
    get_worker.start()
    read_worker.start()
    assert read_done.wait(5.0)
    assert not get_done.is_set()  # the read completed first, out of order
    assert get_done.wait(5.0)
    get_worker.join(5.0)
    read_worker.join(5.0)
    assert get_result == [{"from": "get"}]
    assert read_result == [[{"m": 1}]]
    backend.dispose()


def test_event_filtering_and_payload_fidelity(tmp_path: Path) -> None:
    payload = {"sessionId": "s1", "turn": {"cost": 1.5, "tokens": {"input": 10}}}
    script = {
        "events": [
            {
                "after_subscribe": 1,
                "delay_ms": 30,
                "session_id": "s1",
                "kind": "status",
                "payload": payload,
            },
            {
                "after_subscribe": 1,
                "delay_ms": 60,
                "session_id": "s2",
                "kind": "status",
                "payload": {"other": True},
            },
            {
                "after_subscribe": 1,
                "delay_ms": 90,
                "session_id": "s1",
                "kind": "ended",
                "payload": {"mode": "act"},
            },
            {
                "after_subscribe": 2,
                "delay_ms": 200,
                "session_id": "s1",
                "kind": "status",
                "payload": payload,
            },
            {
                "after_subscribe": 2,
                "delay_ms": 230,
                "session_id": "s2",
                "kind": "status",
                "payload": {"other": True},
            },
            {
                "after_subscribe": 2,
                "delay_ms": 260,
                "session_id": "s1",
                "kind": "ended",
                "payload": {"mode": "act"},
            },
        ]
    }
    command, child_env, _ = _scripted_child(tmp_path, "events", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    filtered: list[ClineSessionEvent] = []
    unfiltered: list[ClineSessionEvent] = []
    first = backend.subscribe("s1", filtered.append)
    second = backend.subscribe(None, unfiltered.append)
    # A scripted event is delivered to every active matching subscription.
    _wait_until(lambda: len(filtered) >= 4 and len(unfiltered) >= 6)
    assert [(event.session_id, event.kind) for event in filtered] == [
        ("s1", "status"),
        ("s1", "ended"),
        ("s1", "status"),
        ("s1", "ended"),
    ]
    assert [event.payload for event in unfiltered] == [
        payload,
        {"other": True},
        {"mode": "act"},
        payload,
        {"other": True},
        {"mode": "act"},
    ]
    assert json.dumps(payload) not in repr(
        filtered[0]
    )  # event payloads never enter representations
    first.unsubscribe()
    second.unsubscribe()
    backend.dispose()


def test_listener_failure_reentrancy_and_independent_progress(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "get": [
                {"ok": {"status": "ok"}},
                {"ok": {"status": "ok"}},
                {"ok": {"status": "ok"}},
                {"ok": {"status": "ok"}},
            ]
        },
        "events": [
            {
                "after_subscribe": 1,
                "delay_ms": 30,
                "session_id": "s1",
                "kind": "status",
                "payload": {"n": 1},
            },
            {
                "after_subscribe": 1,
                "delay_ms": 160,
                "session_id": "s1",
                "kind": "status",
                "payload": {"n": 2},
            },
        ],
    }
    command, child_env, _ = _scripted_child(tmp_path, "listener", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    seen: list[Any] = []
    reentrant_results: list[Any] = []

    def failing_listener(event: ClineSessionEvent) -> None:
        seen.append(event.payload["n"])
        raise RuntimeError("deliberate listener failure")

    def reentrant_listener(event: ClineSessionEvent) -> None:
        reentrant_results.append(backend.get("cline-session-1"))

    backend.subscribe("s1", failing_listener)
    backend.subscribe("s1", reentrant_listener)
    independent = backend.get("cline-session-1")  # completes while listeners dispatch
    assert independent == {"status": "ok"}
    _wait_until(lambda: len(seen) >= 2 and len(reentrant_results) >= 2)
    assert seen == [1, 2]  # a throwing listener did not stop later deliveries
    assert reentrant_results == [{"status": "ok"}, {"status": "ok"}]  # reentrant calls were served
    backend.dispose()


def test_unsubscribe_is_idempotent_and_isolated(tmp_path: Path) -> None:
    script = {
        "events": [
            {
                "after_subscribe": 1,
                "delay_ms": 30,
                "session_id": "s1",
                "kind": "status",
                "payload": {"n": 1},
            },
            {
                "after_subscribe": 2,
                "delay_ms": 400,
                "session_id": "s1",
                "kind": "status",
                "payload": {"n": 2},
            },
        ]
    }
    command, child_env, record_path = _scripted_child(tmp_path, "unsub", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    first: list[ClineSessionEvent] = []
    second: list[ClineSessionEvent] = []
    first_handle = backend.subscribe("s1", first.append)
    second_handle = backend.subscribe("s1", second.append)
    _wait_until(lambda: len(first) >= 1 and len(second) >= 1)
    first_handle.unsubscribe()
    first_handle.unsubscribe()  # idempotent: exactly one wire unsubscribe below
    _wait_until(lambda: len(second) >= 2)
    assert [event.payload["n"] for event in first] == [1]  # no delivery after unsubscribe
    assert [event.payload["n"] for event in second] == [1, 2]  # the other handle is isolated
    second_handle.unsubscribe()
    backend.dispose()
    assert (
        len([call for call in _recorded_calls(record_path) if call["method"] == "unsubscribe"]) == 2
    )


def test_queued_events_cannot_reach_an_unsubscribed_listener(tmp_path: Path) -> None:
    script = {
        "events": [
            {
                "after_subscribe": 1,
                "delay_ms": 30,
                "session_id": "s1",
                "kind": "status",
                "payload": {"n": 1},
            },
            {
                "after_subscribe": 1,
                "delay_ms": 60,
                "session_id": "s1",
                "kind": "status",
                "payload": {"n": 2},
            },
        ]
    }
    command, child_env, record_path = _scripted_child(tmp_path, "queued", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    seen: list[Any] = []
    started = threading.Event()
    gate = threading.Event()

    def blocking_listener(event: ClineSessionEvent) -> None:
        seen.append(event.payload["n"])
        started.set()
        assert gate.wait(5.0)  # hold the single dispatcher busy; event 2 stays queued

    subscription = backend.subscribe("s1", blocking_listener)
    assert started.wait(5.0)  # event 1 is executing; event 2 is queued behind it
    subscription.unsubscribe()  # removes the local registration synchronously
    assert subscription.active is False
    gate.set()  # release the in-execution callback
    time.sleep(0.3)  # the dispatcher drains: the queued event must be dropped
    assert seen == [1]  # the queued event never reached the unsubscribed listener
    subscription.unsubscribe()  # idempotent
    backend.dispose()
    assert (
        len([call for call in _recorded_calls(record_path) if call["method"] == "unsubscribe"]) == 1
    )


@pytest.mark.parametrize(
    ("method", "error", "expected_type", "expected"),
    [
        ("connect", {"kind": "remote_attachment_rejected"}, ClineRemoteAttachmentRejectedError, {}),
        (
            "connect",
            {"kind": "remote_attachment_unavailable"},
            ClineRemoteAttachmentUnavailableError,
            {},
        ),
        ("send", {"kind": "uncertain_outcome"}, ClineBackendUncertainOutcomeError, {}),
        ("send", {"kind": "session_not_found"}, ClineSessionNotFoundError, {}),
        (
            "get",
            {"kind": "sdk_operation_rejected", "code": "hub_connection_closed", "close_code": 1006},
            ClineSdkOperationRejectedError,
            {"code": "hub_connection_closed", "details": {"close_code": 1006}},
        ),
        (
            "get",
            {"kind": "wire_protocol", "reason": "invalid_params"},
            ClineBridgeProtocolError,
            {"reason": "invalid_params"},
        ),
        ("get", {"kind": "mystery"}, ClineBackendUncertainOutcomeError, {}),
    ],
)
def test_wire_error_classification_is_conservative_and_sanitized(
    tmp_path: Path,
    method: str,
    error: dict[str, Any],
    expected_type: type[Exception],
    expected: dict[str, Any],
) -> None:
    script = {"sentinel": True, "outcomes": {method: [{"error": error}]}}
    command, child_env, _ = _scripted_child(tmp_path, "err", script)
    backend = _make_backend(command, child_env)
    if method == "connect":
        with pytest.raises(expected_type) as raised:
            backend.connect(_remote_config())
    else:
        backend.connect(_remote_config())
        backend.start(_start_request())
        with pytest.raises(expected_type) as raised:
            if method == "send":
                backend.send("cline-session-1", "probe prompt")
            else:
                backend.get("cline-session-1")
    failure = raised.value
    for text in (str(failure), repr(failure)):
        assert "SECRET-SENTINEL" not in text
        assert "probe prompt" not in text
    for attribute, value in expected.items():
        assert getattr(failure, attribute) == value
    if isinstance(failure, ClineBridgeProtocolError):
        assert (
            failure.reason != "session_not_found"
        )  # wire reasons stay distinct from session absence
    backend.dispose()


def test_operations_before_connect_fail_not_attached_without_spawning(tmp_path: Path) -> None:
    marker = tmp_path / "spawned.marker"
    child = tmp_path / "marker-child.py"
    child.write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).write_text('spawned')\n", encoding="utf-8"
    )
    backend = ClineBridgeProcessBackend(
        command=[sys.executable, str(child)], request_timeout_seconds=2.0
    )
    with pytest.raises(ClineBridgeProtocolError) as raised:
        backend.start(_start_request())
    assert raised.value.reason == "not_attached"
    with pytest.raises(ClineBridgeProtocolError):
        backend.send("s", "probe prompt")
    with pytest.raises(ClineBridgeProtocolError):
        backend.get("s")
    with pytest.raises(ClineBridgeProtocolError):
        backend.subscribe("s", lambda event: None)
    backend.dispose()  # no-op without an attachment
    assert not marker.exists()  # no child was ever launched


def test_timeout_invalidates_attachment_until_explicit_reconnect(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "send": [{"delay_ms": 30000}],
            "read_messages": [{"ok": [{"role": "user", "parts": []}]}],
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "timeout", script)
    backend = _make_backend(command, child_env, request_timeout=0.3)
    backend.connect(_remote_config())
    backend.start(_start_request())
    subscription = backend.subscribe("cline-session-1", lambda _: None)
    assert not subscription.lost
    started_at = time.monotonic()
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.send("cline-session-1", "probe prompt")  # bounded wait, not the scripted delay
    assert subscription.lost
    assert time.monotonic() - started_at < 3.0
    with pytest.raises(ClineBridgeProtocolError) as raised:
        backend.get("cline-session-1")
    assert raised.value.reason == "not_attached"  # further use requires an explicit reconnect
    with pytest.raises(ClineBridgeProtocolError):
        backend.start(_start_request())

    backend.connect(_remote_config())  # explicit reattachment: a fresh child
    messages = backend.read_messages("cline-session-1")  # same explicitly supplied session ID
    assert messages == [{"role": "user", "parts": []}]
    backend.dispose()

    calls = _recorded_calls(record_path)
    assert len([call for call in calls if call["method"] == "connect"]) == 2
    assert len([call for call in calls if call["method"] == "start"]) == 1  # no implicit start
    assert len([call for call in calls if call["method"] == "send"]) == 1  # no replay


def test_invalid_result_shape_invalidates_attachment_conservatively(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "get": [{"ok": "not-a-json-object"}],
            "read_messages": [{"ok": [{"role": "user", "parts": []}]}],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "shape", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.get("cline-session-1")  # not evidence the effect never happened
    with pytest.raises(ClineBridgeProtocolError) as raised:
        backend.send("cline-session-1", "probe prompt")
    assert raised.value.reason == "not_attached"
    backend.connect(_remote_config())  # explicit reattachment serves the same supplied ID
    assert backend.read_messages("cline-session-1") == [{"role": "user", "parts": []}]
    backend.dispose()


@pytest.mark.parametrize("shape", ["both", "neither"])
def test_malformed_matched_response_invalidates_attachment(tmp_path: Path, shape: str) -> None:
    script = {
        "outcomes": {
            "get": [{"malformed": shape}],
            "read_messages": [{"ok": [{"role": "user", "parts": []}]}],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "malformed", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.get("cline-session-1")  # not evidence the effect never happened
    with pytest.raises(ClineBridgeProtocolError) as raised:
        backend.send("cline-session-1", "probe prompt")
    assert raised.value.reason == "not_attached"
    backend.connect(_remote_config())  # explicit reattachment restores service
    assert backend.read_messages("cline-session-1") == [{"role": "user", "parts": []}]
    backend.dispose()


def test_invalid_envelope_invalidates_attachment_conservatively(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "get": [{"garbage": '{"id": "1.2", "result": 1}', "ok": {"status": "running"}}],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "envelope", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.get("cline-session-1")  # the corrupt frame invalidated the attachment
    with pytest.raises(ClineBridgeProtocolError) as raised:
        backend.send("cline-session-1", "probe prompt")
    assert raised.value.reason == "not_attached"
    backend.dispose()


def test_child_crash_invalidates_and_reconnect_reads_exact_session(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "send": [{"delay_ms": 100, "crash": True}],
            "read_messages": [{"ok": [{"role": "user", "parts": []}]}],
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "reconnect", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    started = backend.start(_start_request())
    session_id = started.session_id
    old_handle = backend.subscribe(session_id, lambda event: None)
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.send(session_id, "probe prompt")
    with pytest.raises(ClineBridgeProtocolError) as raised:
        backend.get(session_id)
    assert raised.value.reason == "not_attached"  # the crashed attachment is invalidated

    backend.connect(_remote_config())  # explicit reattachment: a fresh child
    messages = backend.read_messages(session_id)  # same explicitly supplied session ID
    assert messages == [{"role": "user", "parts": []}]
    old_handle.unsubscribe()  # must not touch the new attachment
    backend.dispose()

    calls = _recorded_calls(record_path)
    starts = [call for call in calls if call["method"] == "start"]
    sends = [call for call in calls if call["method"] == "send"]
    unsubscribes = [call for call in calls if call["method"] == "unsubscribe"]
    reads = [call for call in calls if call["method"] == "read_messages"]
    assert len(starts) == 1  # no implicit start or session replacement
    assert len(sends) == 1  # no implicit send or replay
    assert unsubscribes == []  # old handles never reach a new attachment
    assert reads[0]["args"] == {"session_id": session_id}


def test_malformed_frame_invalidates_attachment_conservatively(tmp_path: Path) -> None:
    script = {
        "outcomes": {"get": [{"garbage": "definitely not json", "ok": {"status": "running"}}]}
    }
    command, child_env, _ = _scripted_child(tmp_path, "corrupt", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.get("cline-session-1")
    with pytest.raises(ClineBridgeProtocolError) as raised:
        backend.send("cline-session-1", "probe prompt")
    assert raised.value.reason == "not_attached"
    backend.dispose()


def test_dispose_unblocks_waiters_repeatable_and_leaves_no_workers(tmp_path: Path) -> None:
    script = {"outcomes": {"send": [{"delay_ms": 30000}]}}
    command, child_env, record_path = _scripted_child(tmp_path, "dispose", script)
    backend = _make_backend(command, child_env, request_timeout=30.0)
    # Snapshot bridge-worker threads so the final assertion proves this test
    # left no NEW workers behind, independent of any earlier test's leakage.
    bridge_threads_before = {
        thread.ident
        for thread in threading.enumerate()
        if thread.name.startswith("openorc-cline-bridge-")
    }
    backend.connect(_remote_config())
    backend.start(_start_request())
    outcomes: list[BaseException | None] = []

    def run_send() -> None:
        try:
            backend.send("cline-session-1", "probe prompt")
            outcomes.append(None)
        except Exception as error:  # the test records the classified failure
            outcomes.append(error)

    worker = threading.Thread(target=run_send)
    worker.start()
    time.sleep(0.15)  # let the send dispatch
    disposed_at = time.monotonic()
    backend.dispose()
    worker.join(5.0)
    assert not worker.is_alive()
    assert time.monotonic() - disposed_at < 5.0  # bounded, not the scripted 30s
    assert outcomes and isinstance(outcomes[0], ClineBackendUncertainOutcomeError)
    backend.dispose()  # idempotent repeat
    lingering = [
        thread.name
        for thread in threading.enumerate()
        if thread.name.startswith("openorc-cline-bridge-")
        and thread.ident not in bridge_threads_before
    ]
    assert lingering == []
    assert not any(
        call["method"] in ("dispose", "stop", "abort") for call in _recorded_calls(record_path)
    )


def test_pre_dispatch_launch_failures_are_known_failures(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    backend = ClineBridgeProcessBackend(command=[str(tmp_path / "missing-node")])
    with pytest.raises(ClineRemoteAttachmentUnavailableError) as raised:
        backend.connect(_remote_config())
    assert raised.value.__cause__ is None and raised.value.__context__ is None
    monkeypatch.setenv("OPENORC_CLINE_BRIDGE_ENTRYPOINT", str(tmp_path / "missing-cli.js"))
    with pytest.raises(ClineRemoteAttachmentUnavailableError):
        ClineBridgeProcessBackend().connect(_remote_config())
    monkeypatch.setenv("OPENORC_CLINE_BRIDGE_NODE", str(tmp_path / "missing-node"))
    with pytest.raises(ClineRemoteAttachmentUnavailableError):
        ClineBridgeProcessBackend().connect(_remote_config())


def test_default_launch_resolution_targets_the_built_entrypoint() -> None:
    entrypoint = _default_entrypoint_path()
    assert entrypoint.name == "cli.js"
    if (entrypoint.parents[1] / "package.json").is_file():  # the bridge package is present
        assert entrypoint.is_file()


def test_unserializable_inputs_fail_before_dispatch_sanitized(tmp_path: Path) -> None:
    command, child_env, record_path = _scripted_child(tmp_path, "serial", {})
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    with pytest.raises(ValueError) as raised:
        backend.start(_start_request(tool_policies={"policy": {"bad": object()}}))
    assert raised.value.__cause__ is None and raised.value.__context__ is None
    assert [call["method"] for call in _recorded_calls(record_path)] == [
        "connect"
    ]  # never dispatched
    backend.dispose()


def test_sensitive_values_never_enter_errors_or_diagnostics(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "send": [{"error": {"kind": "uncertain_outcome"}}],
            "get": [{"error": {"kind": "session_not_found"}}],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "hygiene", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())  # carries TOKEN-SENTINEL
    backend.start(_start_request(rules="PROMPT-SENTINEL rules"))
    failures: list[Exception] = []
    with pytest.raises(ClineBackendUncertainOutcomeError) as first:
        backend.send("cline-session-1", "PROMPT-SENTINEL prompt")
    failures.append(first.value)
    with pytest.raises(ClineSessionNotFoundError) as second:
        backend.get("missing-session")
    failures.append(second.value)
    for failure in failures:
        for text in (str(failure), repr(failure)):
            assert "TOKEN-SENTINEL" not in text
            assert "PROMPT-SENTINEL" not in text
    backend.dispose()


def _seam_missing_reason() -> str | None:
    if shutil.which("node") is None:
        return "the node executable is not on PATH"
    if not _BUILT_BRIDGE_CORE.is_file():
        return "the built bridge dist/bridge.js is missing (build packages/cline-sdk-bridge first)"
    if not _SPAWN_HARNESS.is_file():
        return "the D3 spawn harness is missing"
    return None


@pytest.fixture
def node_seam(tmp_path: Path) -> Iterator[tuple[list[str], dict[str, str], Path]]:
    """The real Python-to-Node seam launch: D3's scripted spawn harness.

    Skips when prerequisites are unavailable in ordinary Python-only
    environments; with OPENORC_BRIDGE_SEAM_REQUIRED=1 (CI's python-checks
    job builds the bridge first) a missing prerequisite is a hard failure.
    """
    reason = _seam_missing_reason()
    if reason is not None:
        if os.environ.get(_SEAM_REQUIRED_ENV) == "1":
            pytest.fail(f"required Python-to-Node bridge seam test could not execute: {reason}")
        pytest.skip(f"bridge seam prerequisites unavailable: {reason}")
    harness_script = {
        "events": [
            {
                "afterSubscribe": 1,
                "delayMs": 50,
                "sessionId": "cline-session-1",
                "kind": "status",
                "payload": {"sessionId": "cline-session-1", "extra": {"deep": [1, 2, 3]}},
            }
        ],
        "outcomes": {
            "read_messages": [
                {"ok": [{"role": "user", "parts": [{"type": "text", "text": "persisted"}]}]}
            ]
        },
    }
    script_path = tmp_path / "seam-script.json"
    script_path.write_text(json.dumps(harness_script), encoding="utf-8")
    record_path = tmp_path / "seam-record.jsonl"
    command = ["node", str(_SPAWN_HARNESS)]
    child_env = {
        "OPENORC_BRIDGE_FAKE_SCRIPT": str(script_path),
        "OPENORC_BRIDGE_FAKE_RECORD": str(record_path),
    }
    yield command, child_env, record_path


def _require_seam_launch(
    tmp_path: Path, harness_script: dict[str, Any]
) -> tuple[list[str], dict[str, str], Path] | None:
    """Launch prerequisites for an extra seam scenario, or None to skip.

    Mirrors the ``node_seam`` gating: a hard failure under
    ``OPENORC_BRIDGE_SEAM_REQUIRED=1``, a skip otherwise."""
    reason = _seam_missing_reason()
    if reason is not None:
        if os.environ.get(_SEAM_REQUIRED_ENV) == "1":
            pytest.fail(f"required Python-to-Node bridge seam test could not execute: {reason}")
        pytest.skip(f"bridge seam prerequisites unavailable: {reason}")
    script_path = tmp_path / "seam-script.json"
    script_path.write_text(json.dumps(harness_script), encoding="utf-8")
    record_path = tmp_path / "seam-record.jsonl"
    command = ["node", str(_SPAWN_HARNESS)]
    child_env = {
        "OPENORC_BRIDGE_FAKE_SCRIPT": str(script_path),
        "OPENORC_BRIDGE_FAKE_RECORD": str(record_path),
    }
    return command, child_env, record_path


def test_real_bridge_seam_projects_only_the_discovery_allowlist(tmp_path: Path) -> None:
    # The end-to-end containment proof: the REAL Node bridge receives a
    # secret-bearing native providers.list reply and the Python backend only
    # ever sees the allowlisted projected facts.
    launch = _require_seam_launch(
        tmp_path,
        {
            "outcomes": {
                "list_providers": [
                    {
                        "ok": {
                            "providers": [
                                {
                                    "id": "anthropic",
                                    "name": "Anthropic",
                                    "enabled": True,
                                    "configured": True,
                                    "models": 3,
                                    "apiKey": "sk-ant-SECRET-VALUE",
                                    "configValues": {"apiKey": "SECRET"},
                                    "modelList": [{"id": "m", "name": "M"}],
                                }
                            ],
                            "settingsPath": "/home/user/.cline/settings.json",
                        }
                    }
                ],
                "list_provider_models": [
                    {
                        "ok": {
                            "providerId": "anthropic",
                            "models": [
                                {
                                    "id": "anthropic/claude-sonnet-4",
                                    "name": "Claude Sonnet 4",
                                    "contextWindow": 200000,
                                    "featured": {"tier": "recommended", "rank": 1},
                                }
                            ],
                        }
                    }
                ],
            }
        },
    )
    assert launch is not None
    command, child_env, record_path = launch
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    assert backend.list_providers() == [
        ClineProvider(
            id="anthropic", name="Anthropic", enabled=True, configured=True, model_count=3
        )
    ]
    assert backend.list_provider_models("anthropic") == [
        ClineProviderModel(
            id="anthropic/claude-sonnet-4",
            name="Claude Sonnet 4",
            description=None,
            context_window=200000,
            supports_attachments=None,
            supports_vision=None,
            supports_reasoning=None,
            operation=None,
            operation_modes=None,
            input_modalities=None,
            output_modalities=None,
        )
    ]
    backend.dispose()

    # No secret-bearing value ever crossed into any recorded call or reply.
    recorded = _recorded_calls(record_path)
    assert not any("SECRET" in json.dumps(call) for call in recorded)


def test_real_python_to_node_bridge_seam(node_seam: tuple[list[str], dict[str, str], Path]) -> None:
    command, child_env, record_path = node_seam
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    started = backend.start(_start_request())
    assert started == ClineStartResult(session_id="cline-session-1", result=None)
    assert backend.send("cline-session-1", "probe prompt") is None  # SDK undefined → JSON null
    assert backend.get("cline-session-1") is None
    messages = [{"role": "user", "parts": [{"type": "text", "text": "persisted"}]}]
    assert backend.read_messages("cline-session-1") == messages
    assert backend.resume_session(_resume_request("cline-session-1")) == ClineResumeResult(
        session_id="cline-session-1"
    )
    received: list[ClineSessionEvent] = []
    subscription = backend.subscribe("cline-session-1", received.append)
    _wait_until(lambda: len(received) >= 1)
    assert received[0].session_id == "cline-session-1"
    assert received[0].kind == "status"
    assert received[0].payload == {"sessionId": "cline-session-1", "extra": {"deep": [1, 2, 3]}}
    subscription.unsubscribe()
    backend.stop("cline-session-1")
    backend.dispose()

    calls = _recorded_calls(record_path)
    by_method = {call["method"]: call["args"] for call in calls}
    assert by_method["factory"] == {  # the real child received the flattened remote inputs
        "endpoint": "https://hub.example.test",
        "client_identity": "openorc-test",
        "auth_token": "TOKEN-SENTINEL",
        "remote_options": {"region": "test"},
    }
    starts = [call for call in calls if call["method"] == "start"]
    first_config = starts[0]["args"]["config"]
    assert first_config["providerId"] == "provider-x"  # the D2 bundle mapped verbatim
    assert first_config["mode"] == "plan"
    assert "sessionId" not in first_config  # fresh construction carries no session ID
    resumes = [call for call in calls if call["method"] == "resume"]
    assert len(resumes) == 1
    resume_args = resumes[0]["args"]
    assert resume_args["sessionId"] == "cline-session-1"  # same exact external ID
    assert resume_args["construction"]["mode"] == "act"
    assert resume_args["construction"]["cwd"] == "/workspace/producer"
    assert "initialMessages" not in resume_args  # no transcript ever crosses the seam
    assert not any(call["method"] in ("dispose", "unsubscribe") for call in calls)


def test_enqueue_returns_the_verified_admission(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "enqueue": [
                {"ok": {"run_id": "hub-run-9", "accepted_at": 1794712612935, "queue_position": 2}}
            ]
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "enqueue", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    admission = backend.enqueue("sess-1", "detached turn")
    assert admission == ClineRunAdmission(
        run_id="hub-run-9", accepted_at=1794712612935, queue_position=2
    )
    backend.dispose()

    calls = [call for call in _recorded_calls(record_path) if call["method"] == "enqueue"]
    assert calls[0]["args"] == {"session_id": "sess-1", "prompt": "detached turn"}


def test_enqueue_maps_refusal_uncertainty_and_session_absence(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "enqueue": [
                {"error": {"kind": "sdk_operation_rejected", "code": "run_admission_rejected"}},
                {"error": {"kind": "uncertain_outcome"}},
                {"error": {"kind": "session_not_found"}},
            ]
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "enqueue-kinds", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineSdkOperationRejectedError) as refused:
        backend.enqueue("sess-1", "turn")
    assert refused.value.code == "run_admission_rejected"
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "turn")
    with pytest.raises(ClineSessionNotFoundError):
        backend.enqueue("sess-1", "turn")
    backend.dispose()


# --- bounded enqueue-admission diagnostics (issue #564) ----------------------


def _uncertain_admission_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record for record in caplog.records if "runtime_admission_uncertain" in record.getMessage()
    ]


def test_enqueue_uncertain_error_carries_bounded_admission_evidence(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {
        "outcomes": {
            "enqueue": [
                {
                    "error": {
                        "kind": "uncertain_outcome",
                        "diagnostic": {"stage": "command_pending", "reason": "command_timeout"},
                    }
                }
            ]
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "enqueue-evidence", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    claim_id = uuid.uuid4()
    receipt_id = uuid.uuid4()
    with (
        admission_diagnostic_context(
            workspace_id=str(workspace_id),
            task_id=str(task_id),
            operation="planning_revise_dispatch",
            send_claim_id=str(claim_id),
            receipt_id=str(receipt_id),
        ),
        pytest.raises(ClineBackendUncertainOutcomeError),
    ):
        backend.enqueue("sess-1", "turn")
    # The scoped binding is always reset in ``finally``.
    assert admission_diagnostic_context_snapshot() is None
    backend.dispose()

    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 1
    record = warnings[0]
    message = record.getMessage()
    assert "runtime_admission_uncertain" in message
    assert f"workspace_id={workspace_id}" in message
    assert f"task_id={task_id}" in message
    assert "operation=planning_revise_dispatch" in message
    assert f"send_claim_id={claim_id}" in message
    assert f"receipt_id={receipt_id}" in message
    assert "stage=command_pending" in message
    assert "reason=command_timeout" in message
    elapsed = record.__dict__["openorc.runtime_admission_elapsed_ms"]
    assert type(elapsed) is int and elapsed >= 0
    assert record.__dict__["openorc.runtime_admission_stage"] == "command_pending"
    assert record.__dict__["openorc.runtime_admission_reason"] == "command_timeout"
    assert record.__dict__["openorc.workspace_id"] == str(workspace_id)
    assert record.__dict__["openorc.task_id"] == str(task_id)
    assert record.__dict__["openorc.operation"] == "planning_revise_dispatch"
    assert record.__dict__["openorc.send_claim_id"] == str(claim_id)
    assert record.__dict__["openorc.detached_turn_receipt_id"] == str(receipt_id)
    # Exactly one enqueue dispatch: the evidence never authorizes a resend.
    enqueue_calls = [call for call in _recorded_calls(record_path) if call["method"] == "enqueue"]
    assert len(enqueue_calls) == 1


def test_enqueue_diagnostic_unfamiliar_values_degrade_without_leakage(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {
        "outcomes": {
            "enqueue": [
                {
                    "error": {
                        "kind": "uncertain_outcome",
                        "diagnostic": {
                            "stage": "HUB-EVIL-STAGE with spaces",
                            "reason": "EVIL-REASON-SENTINEL",
                            "payload": "SECRET-PAYLOAD-SENTINEL",
                        },
                    }
                }
            ]
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "enqueue-evil", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError) as raised:
        backend.enqueue("sess-1", "turn")
    backend.dispose()

    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "stage=unknown" in message
    assert "reason=unknown" in message
    # No raw or malformed detail reaches the message, the record, or the error.
    for sentinel in ("HUB-EVIL-STAGE", "EVIL-REASON-SENTINEL", "SECRET-PAYLOAD-SENTINEL"):
        assert sentinel not in message
        assert sentinel not in str(warnings[0].__dict__)
        assert sentinel not in str(raised.value)


def test_enqueue_malformed_diagnostic_shapes_degrade_independently_without_reader_loss(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Malformed diagnostic values — unhashable JSON arrays and objects among
    them — degrade stage and reason independently to ``unknown`` on the reader
    thread without raising, and the attachment stays fully usable afterwards
    (issue #564 PR review)."""
    caplog.set_level(logging.WARNING)
    script = {
        "outcomes": {
            "enqueue": [
                {
                    "error": {
                        "kind": "uncertain_outcome",
                        "diagnostic": {"stage": ["hub_acquire"], "reason": "command_timeout"},
                    }
                },
                {
                    "error": {
                        "kind": "uncertain_outcome",
                        "diagnostic": {"stage": "command_pending", "reason": {"deep": "junk"}},
                    }
                },
                # A healthy scripted reply on the same attachment proves the
                # reader survived and a new dispatch is served.
                {"ok": {"run_id": "hub-run-9", "accepted_at": 1794712612935, "queue_position": 2}},
            ]
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "enqueue-shapes", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "first turn")
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "second turn")
    # The same attachment still serves a successful admission: the malformed
    # evidence never invalidated the transport and never disturbed unrelated
    # pending calls or subscriptions.
    admission = backend.enqueue("sess-1", "third turn")
    assert admission == ClineRunAdmission(
        run_id="hub-run-9", accepted_at=1794712612935, queue_position=2
    )
    backend.dispose()

    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 2
    first = warnings[0].getMessage()
    second = warnings[1].getMessage()
    assert "stage=unknown" in first and "reason=command_timeout" in first
    assert "stage=command_pending" in second and "reason=unknown" in second
    # Exactly three enqueue dispatches on one attachment generation: no
    # reader death, no resend of either uncertain admission.
    enqueue_calls = [call for call in _recorded_calls(record_path) if call["method"] == "enqueue"]
    assert len(enqueue_calls) == 3


def test_enqueue_error_without_diagnostic_keeps_older_bridge_compatibility(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {"outcomes": {"enqueue": [{"error": {"kind": "uncertain_outcome"}}]}}
    command, child_env, _ = _scripted_child(tmp_path, "enqueue-legacy", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "turn")
    backend.dispose()

    # No SDK progress was reported and no local step applies: no evidence
    # warning; the outcome classification is unchanged.
    assert _uncertain_admission_warnings(caplog) == []


def test_enqueue_bridge_timeout_records_the_local_step(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {
        "outcomes": {
            "enqueue": [
                {
                    "delay_ms": 2000,
                    "ok": {"run_id": "hub-run-1", "accepted_at": 1, "queue_position": 0},
                }
            ]
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "enqueue-timeout", script)
    backend = _make_backend(command, child_env, request_timeout=0.3)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "turn")
    backend.dispose()

    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "stage=bridge_timeout" in message
    assert "reason=unknown" in message


def test_enqueue_attachment_loss_records_the_local_step(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {"outcomes": {"enqueue": [{"crash": True}]}}
    command, child_env, _ = _scripted_child(tmp_path, "enqueue-crash", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "turn")
    backend.dispose()

    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "stage=bridge_lost" in message
    assert "reason=unknown" in message


def test_enqueue_malformed_envelope_records_the_local_step(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {"outcomes": {"enqueue": [{"malformed": "both"}]}}
    command, child_env, _ = _scripted_child(tmp_path, "enqueue-malformed", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "turn")
    backend.dispose()

    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "stage=invalid_rpc_response" in message
    assert "reason=unknown" in message


def test_enqueue_invalid_result_records_the_local_step(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {"outcomes": {"enqueue": [{"ok": {"unexpected": "shape"}}]}}
    command, child_env, _ = _scripted_child(tmp_path, "enqueue-invalid", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.enqueue("sess-1", "turn")
    backend.dispose()

    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "stage=invalid_rpc_result" in message
    assert "reason=unknown" in message


def test_non_enqueue_uncertain_failure_emits_no_admission_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    script = {"outcomes": {"send": [{"error": {"kind": "uncertain_outcome"}}]}}
    command, child_env, _ = _scripted_child(tmp_path, "send-uncertain", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.send("sess-1", "ordinary prompt")
    backend.dispose()

    assert _uncertain_admission_warnings(caplog) == []


# --- normalized runtime-failure detail through the real bridge path (issue
# --- #612) ---------------------------------------------------------------


def test_enqueue_diagnostic_survives_normalization_with_attempt_identity(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """The observed stage/reason reach the normalized report through the real
    bridge-to-classifier conversion, with the attempt identity carried under
    its own fields — never injected at the test seam."""
    caplog.set_level(logging.WARNING)
    script = {
        "outcomes": {
            "enqueue": [
                {
                    "error": {
                        "kind": "uncertain_outcome",
                        "diagnostic": {"stage": "hub_acquire", "reason": "connect_timeout"},
                    }
                }
            ]
        }
    }
    command, child_env, record_path = _scripted_child(tmp_path, "enqueue-612", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    backend.start(_start_request())
    workspace_id = uuid.uuid4()
    task_id = uuid.uuid4()
    claim_token = uuid.uuid4()
    receipt_id = uuid.uuid4()
    with (
        admission_diagnostic_context(
            workspace_id=str(workspace_id),
            task_id=str(task_id),
            operation="planning_bootstrap_prepare",
            receipt_id=str(receipt_id),
            attempt_kind="planning_bootstrap_claim",
            attempt_id=str(claim_token),
        ),
        pytest.raises(ClineBackendUncertainOutcomeError) as excinfo,
    ):
        backend.enqueue("sess-1", "turn")
    assert admission_diagnostic_context_snapshot() is None
    backend.dispose()

    # The admission seam owns the detail: the single #564 warning carries the
    # bound identifiers (the claim under its OWN attempt fields, never as a
    # send claim) plus the observed evidence.
    warnings = _uncertain_admission_warnings(caplog)
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert "attempt_kind=planning_bootstrap_claim" in message
    assert f"attempt_id={claim_token}" in message
    assert "send_claim_id=unknown" in message
    assert f"receipt_id={receipt_id}" in message
    assert "stage=hub_acquire" in message
    assert "reason=connect_timeout" in message
    record = warnings[0]
    assert record.__dict__["openorc.original_attempt_kind"] == "planning_bootstrap_claim"
    assert record.__dict__["openorc.original_attempt_id"] == str(claim_token)
    assert record.__dict__["openorc.detached_turn_receipt_id"] == str(receipt_id)

    # The backend error carries exactly the observed evidence with the
    # admission seam's ownership, and no caught backend chain remains.
    error = excinfo.value
    assert error.admission_stage == "hub_acquire"
    assert error.admission_reason == "connect_timeout"
    assert error.diagnostic_owner == "runtime_admission_warning"
    assert error.__cause__ is None and error.__context__ is None

    # The real conversion lands the observed stage/reason on the normalized
    # report with the exact uncertainty subtype preserved.
    failure = classify_backend_failure(error, operation="enqueue")
    assert type(failure) is AgentRuntimeDeliveryUncertainError
    detail = failure.failure_detail
    assert detail is not None
    assert detail.operation == "hub_acquire"
    assert detail.reason == "connect_timeout"
    assert detail.elapsed_ms is None
    assert detail.diagnostic_owner == "runtime_admission_warning"
    # The evidence never changes the classification or authorizes a resend.
    enqueue_calls = [call for call in _recorded_calls(record_path) if call["method"] == "enqueue"]
    assert len(enqueue_calls) == 1


def test_non_enqueue_timeout_reason_flows_to_the_shared_handoff(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A non-enqueue uncertain timeout keeps its observed reason through
    normalization with the shared-handoff ownership; the admission emitter
    stays enqueue-only."""
    caplog.set_level(logging.WARNING)
    script = {
        "outcomes": {
            "list_runs": [
                {
                    "error": {
                        "kind": "uncertain_outcome",
                        "diagnostic": {"reason": "command_timeout"},
                    }
                }
            ]
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "list-runs-612", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    with pytest.raises(ClineBackendUncertainOutcomeError) as excinfo:
        backend.list_runs("sess-1")
    backend.dispose()

    # No admission warning: the #564 emitter is enqueue-only.
    assert _uncertain_admission_warnings(caplog) == []

    error = excinfo.value
    assert error.admission_reason == "command_timeout"
    assert error.admission_stage is None
    assert error.diagnostic_owner == "task_workflow_handoff"
    failure = classify_backend_failure(error, operation="list_runs")
    assert type(failure) is AgentRuntimeDeliveryUncertainError
    detail = failure.failure_detail
    assert detail is not None
    assert detail.operation == "list_runs"
    assert detail.reason == "command_timeout"
    assert detail.diagnostic_owner == "task_workflow_handoff"


def test_list_runs_returns_status_only_records_opaquely(tmp_path: Path) -> None:
    records = [
        {"runId": "r1", "state": "queued", "acceptedAt": 1794712612934},
        {"runId": "r2", "state": "failed", "error": "session not found"},
    ]
    script = {"outcomes": {"list_runs": [{"ok": records}]}}
    command, child_env, record_path = _scripted_child(tmp_path, "list-runs", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    assert backend.list_runs("sess-1") == records
    assert backend.list_runs(None) == []  # unscripted default is the empty runs array
    backend.dispose()

    calls = [call for call in _recorded_calls(record_path) if call["method"] == "list_runs"]
    assert calls[0]["args"] == {"session_id": "sess-1"}
    assert calls[1]["args"] == {"session_id": None}


def test_list_runs_malformed_observation_is_uncertain_not_empty_evidence(tmp_path: Path) -> None:
    script = {"outcomes": {"list_runs": [{"ok": {}}]}}
    command, child_env, _ = _scripted_child(tmp_path, "list-runs-bad", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    with pytest.raises(ClineBackendUncertainOutcomeError):
        backend.list_runs(None)
    backend.dispose()


def test_list_providers_returns_the_typed_allowlisted_projection(tmp_path: Path) -> None:
    # The wire result is the bridge's post-projection allowlist; the extra
    # unknown key proves containment — a projected record can never carry a
    # field the declared value type does not declare.
    projected = [
        {
            "id": "anthropic",
            "name": "Anthropic",
            "enabled": True,
            "configured": True,
            "model_count": 12,
            "apiKey": "sk-ant-SECRET-VALUE",
        },
        {
            "id": "bare",
            "name": "Bare",
            "enabled": False,
            "configured": False,
            "model_count": None,
        },
    ]
    script = {"outcomes": {"list_providers": [{"ok": {"providers": projected}}]}}
    command, child_env, record_path = _scripted_child(tmp_path, "providers", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    assert backend.list_providers() == [
        ClineProvider(
            id="anthropic", name="Anthropic", enabled=True, configured=True, model_count=12
        ),
        ClineProvider(id="bare", name="Bare", enabled=False, configured=False, model_count=None),
    ]
    backend.dispose()

    calls = [call for call in _recorded_calls(record_path) if call["method"] == "list_providers"]
    assert calls[0]["args"] == {}


def test_list_provider_models_forwards_the_verbatim_provider_id(tmp_path: Path) -> None:
    projected = [
        {
            "id": "anthropic/claude-sonnet-4",
            "name": "Claude Sonnet 4",
            "description": "balanced",
            "context_window": 200000,
            "supports_attachments": True,
            "supports_vision": True,
            "supports_reasoning": False,
            "operation": "completion",
            "operation_modes": ["plan", "act"],
            "input_modalities": ["text", "image"],
            "output_modalities": ["text"],
            "featured": {"tier": "recommended", "rank": 1},
        },
        {"id": "m2", "name": "Minimal"},
    ]
    script = {"outcomes": {"list_provider_models": [{"ok": {"models": projected}}]}}
    command, child_env, record_path = _scripted_child(tmp_path, "models", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    requested = "openrouter/anthropic/claude-3"
    assert backend.list_provider_models(requested) == [
        ClineProviderModel(
            id="anthropic/claude-sonnet-4",
            name="Claude Sonnet 4",
            description="balanced",
            context_window=200000,
            supports_attachments=True,
            supports_vision=True,
            supports_reasoning=False,
            operation="completion",
            operation_modes=("plan", "act"),
            input_modalities=("text", "image"),
            output_modalities=("text",),
        ),
        ClineProviderModel(
            id="m2",
            name="Minimal",
            description=None,
            context_window=None,
            supports_attachments=None,
            supports_vision=None,
            supports_reasoning=None,
            operation=None,
            operation_modes=None,
            input_modalities=None,
            output_modalities=None,
        ),
    ]
    backend.dispose()

    calls = [
        call for call in _recorded_calls(record_path) if call["method"] == "list_provider_models"
    ]
    assert calls[0]["args"] == {"provider_id": requested}


def test_subscribe_hub_forwards_hub_event_envelopes_with_envelope_identity(tmp_path: Path) -> None:
    script = {
        "hub_events": [
            {
                "after_subscribe_hub": 1,
                "delay_ms": 10,
                "envelope": {
                    "session_id": "sess-1",
                    "kind": "run.started",
                    "sequence": 7,
                    "payload": {"requestId": "hub-run-1"},
                },
            },
            {
                "after_subscribe_hub": 1,
                "delay_ms": 20,
                "envelope": {
                    "session_id": "sess-2",
                    "kind": "run.started",
                    "sequence": 8,
                    "payload": {"requestId": "hub-run-2"},
                },
            },
            {
                "after_subscribe_hub": 1,
                "delay_ms": 30,
                "envelope": {
                    "session_id": "sess-1",
                    "kind": "run.completed",
                    "sequence": 9,
                    "payload": {"reason": "finished", "result": {"text": "done"}},
                },
            },
        ]
    }
    command, child_env, record_path = _scripted_child(tmp_path, "hub-events", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    received: list[ClineHubEvent] = []
    subscription = backend.subscribe_hub("sess-1", received.append)
    _wait_until(lambda: len(received) >= 2)
    subscription.unsubscribe()
    backend.dispose()

    assert received[0].session_id == "sess-1"  # the envelope's own session identity
    assert received[0].kind == "run.started"
    assert received[0].sequence == 7
    assert received[0].payload == {"requestId": "hub-run-1"}
    # The terminal envelope passes through verbatim: no run or request
    # identity is synthesized from result contents.
    assert received[1] == ClineHubEvent(
        session_id="sess-1",
        kind="run.completed",
        sequence=9,
        payload={"reason": "finished", "result": {"text": "done"}},
    )
    calls = [call for call in _recorded_calls(record_path) if call["method"] == "subscribe_hub"]
    assert calls[0]["args"] == {"session_id": "sess-1"}


def test_subscribe_hub_unfiltered_receives_identity_less_envelopes(tmp_path: Path) -> None:
    script = {
        "hub_events": [
            {
                "after_subscribe_hub": 1,
                "delay_ms": 10,
                "envelope": {"kind": "run.started", "payload": {"requestId": "hub-run-1"}},
            }
        ]
    }
    command, child_env, _ = _scripted_child(tmp_path, "hub-events-unfiltered", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    received: list[ClineHubEvent] = []
    subscription = backend.subscribe_hub(None, received.append)
    _wait_until(lambda: len(received) >= 1)
    subscription.unsubscribe()
    backend.dispose()
    assert received[0] == ClineHubEvent(
        session_id=None, kind="run.started", sequence=None, payload={"requestId": "hub-run-1"}
    )


def test_discovery_malformed_projections_are_uncertain_never_empty(tmp_path: Path) -> None:
    # A malformed matched result conservatively invalidates the attachment
    # (the established D4 discipline), so each malformed outcome is followed
    # by an explicit reconnect. The malformed set includes declared provider
    # and model facts present outside their declared types: a wrong-typed
    # fact is a failed read, never a silently rewritten null.
    script = {
        "outcomes": {
            "list_providers": [
                {"ok": {}},
                {"ok": {"providers": [{"name": "no id"}]}},
                {
                    "ok": {
                        "providers": [
                            {"id": "x", "name": "X", "enabled": True, "configured": "yes"}
                        ]
                    }
                },
            ],
            "list_provider_models": [
                {"ok": {}},
                {"ok": {"models": [{"id": "m", "name": 7}]}},
                {"ok": {"models": [{"id": "m", "name": "M", "supportsVision": "yes"}]}},
                {
                    "ok": {
                        "models": [
                            {"id": "m", "name": "M", "inputModalities": ["text", {"deep": 1}]}
                        ]
                    }
                },
            ],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "discovery-bad", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    for _ in range(3):
        with pytest.raises(ClineBackendUncertainOutcomeError):
            backend.list_providers()
        backend.connect(_remote_config())  # explicit reconnect after invalidation
    for _ in range(4):
        with pytest.raises(ClineBackendUncertainOutcomeError):
            backend.list_provider_models("anthropic")
        backend.connect(_remote_config())  # explicit reconnect after invalidation
    backend.dispose()


def test_discovery_native_refusal_maps_to_the_safe_machine_code(tmp_path: Path) -> None:
    script = {
        "outcomes": {
            "list_providers": [
                {"error": {"kind": "sdk_operation_rejected", "code": "provider_error"}}
            ],
            "list_provider_models": [
                {"error": {"kind": "sdk_operation_rejected", "code": "provider_error"}}
            ],
        }
    }
    command, child_env, _ = _scripted_child(tmp_path, "discovery-refusal", script)
    backend = _make_backend(command, child_env)
    backend.connect(_remote_config())
    with pytest.raises(ClineSdkOperationRejectedError) as refused_providers:
        backend.list_providers()
    assert refused_providers.value.code == "provider_error"
    with pytest.raises(ClineSdkOperationRejectedError) as refused_models:
        backend.list_provider_models("anthropic")
    assert refused_models.value.code == "provider_error"
    backend.dispose()


def test_blank_provider_id_fails_before_any_dispatch(tmp_path: Path) -> None:
    script = {"outcomes": {}}
    command, child_env, _ = _scripted_child(tmp_path, "blank-provider", script)
    backend = _make_backend(command, child_env)
    with pytest.raises(ValueError):
        backend.list_provider_models("   ")  # never attached, never dispatched
    backend.dispose()
