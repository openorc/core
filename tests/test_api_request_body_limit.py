"""Tests for the /api/v1 request-body admission bound (issue #429).

Direct-ASGI coverage of the middleware contract (bounded pre-read with
replay, intact accepted-body replay with preserved disconnect signaling,
declared-length fast rejection, scope protection) and TestClient coverage
through the real application: an oversized chunked request against a
body-independent effectful endpoint (the Workspace refresh POST) is refused
with exactly one correlated 413 and the effectful service is never invoked,
while a valid body reaches the route.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from fastapi.testclient import TestClient
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from openorc.api.app import create_app
from openorc.api.request_body_limit import RequestBodyLimitMiddleware
from openorc.services import github_refresh
from openorc.services.errors import NotFoundError

# --- Direct-ASGI middleware contract ------------------------------------------


def _scope(path: str, headers: list[tuple[bytes, bytes]] | None = None) -> Scope:
    return {
        "type": "http",
        "asgi": {"version": "3.0"},
        "method": "POST",
        "path": path,
        "raw_path": path.encode(),
        "headers": headers or [],
        "query_string": b"",
    }


def _recording_downstream(
    received: list[Message],
) -> ASGIApp:
    """A downstream app that consumes the full body, then the disconnect."""

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        while True:
            message = await receive()
            received.append(message)
            if message["type"] == "http.disconnect":
                break
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok"})

    return app


def _scripted_receive(messages: list[Message]) -> Receive:
    iterator = iter(messages)

    async def receive() -> Message:
        try:
            return next(iterator)
        except StopIteration as exc:  # pragma: no cover - test guard
            raise AssertionError("receive was called past the scripted messages") from exc

    return receive


def _collecting_send(sent: list[Message]) -> Send:
    async def send(message: Message) -> None:
        sent.append(message)

    return send


def test_an_accepted_chunked_body_is_replayed_intact_with_disconnect_signaling() -> None:
    received: list[Message] = []
    middleware = RequestBodyLimitMiddleware(_recording_downstream(received), max_body_bytes=16)
    sent: list[Message] = []
    asyncio.run(
        middleware(
            _scope("/api/v1/workspaces/x/refresh"),
            _scripted_receive(
                [
                    {"type": "http.request", "body": b"aaaa", "more_body": True},
                    {"type": "http.request", "body": b"bbbb", "more_body": False},
                    {"type": "http.disconnect"},
                ]
            ),
            _collecting_send(sent),
        )
    )
    bodies = [message.get("body", b"") for message in received if message["type"] == "http.request"]
    # The complete accepted payload is replayed as ONE http.request message.
    assert bodies == [b"aaaabbbb"]
    # Normal ASGI disconnect signaling is preserved after the replay.
    assert any(message["type"] == "http.disconnect" for message in received)
    assert sent[0]["status"] == 200


def test_fragmented_input_is_bounded_by_payload_bytes_not_message_count() -> None:
    """Many small and empty chunks stay within the byte bound and replay as one."""
    received: list[Message] = []
    middleware = RequestBodyLimitMiddleware(_recording_downstream(received), max_body_bytes=1024)
    chunks: list[Message] = [
        {"type": "http.request", "body": b"0123456789", "more_body": True} for _ in range(50)
    ]
    # Empty intermediate messages add payload bytes, never buffer overhead.
    chunks.extend(
        {"type": "http.request", "body": b"", "more_body": True} for _ in range(20)
    )
    chunks.append({"type": "http.request", "body": b"0123456789", "more_body": False})
    chunks.append({"type": "http.disconnect"})
    sent: list[Message] = []
    asyncio.run(
        middleware(
            _scope("/api/v1/workspaces/x/refresh"),
            _scripted_receive(chunks),
            _collecting_send(sent),
        )
    )
    request_messages = [
        message for message in received if message["type"] == "http.request"
    ]
    assert len(request_messages) == 1
    assert request_messages[0].get("body") == b"0123456789" * 51
    assert any(message["type"] == "http.disconnect" for message in received)
    assert sent[0]["status"] == 200


def test_an_oversized_chunked_body_is_refused_before_downstream_execution() -> None:
    async def downstream(scope: Scope, receive: Receive, send: Send) -> None:
        raise AssertionError("the inner app must never run for a refused body")

    middleware = RequestBodyLimitMiddleware(downstream, max_body_bytes=8)
    sent: list[Message] = []
    asyncio.run(
        middleware(
            _scope("/api/v1/workspaces/x/refresh"),
            _scripted_receive(
                [
                    {"type": "http.request", "body": b"x" * 6, "more_body": True},
                    {"type": "http.request", "body": b"y" * 6, "more_body": False},
                ]
            ),
            _collecting_send(sent),
        )
    )
    starts = [message for message in sent if message["type"] == "http.response.start"]
    assert len(starts) == 1 and starts[0]["status"] == 413


def test_a_declared_length_above_the_bound_is_rejected_without_reading() -> None:
    received: list[Message] = []
    middleware = RequestBodyLimitMiddleware(
        _recording_downstream(received),
        max_body_bytes=8,
    )
    sent: list[Message] = []

    async def receive() -> Message:  # pragma: no cover - test guard
        raise AssertionError("the declared-length fast rejection must not read the body")

    asyncio.run(
        middleware(
            _scope("/api/v1/workspaces/x/refresh", [(b"content-length", b"999")]),
            receive,
            _collecting_send(sent),
        )
    )
    assert received == []
    assert sent[0]["status"] == 413


@pytest.mark.parametrize(
    "path",
    [
        "/healthz",
        "/api/github/webhooks",
        "/internal/observer/registrations",
    ],
)
def test_paths_outside_the_versioned_namespace_are_unprotected(path: str) -> None:
    received: list[Message] = []
    middleware = RequestBodyLimitMiddleware(_recording_downstream(received), max_body_bytes=8)
    sent: list[Message] = []
    oversized = b"x" * 64
    asyncio.run(
        middleware(
            _scope(path),
            _scripted_receive(
                [
                    {"type": "http.request", "body": oversized, "more_body": False},
                    {"type": "http.disconnect"},
                ]
            ),
            _collecting_send(sent),
        )
    )
    assert sent[0]["status"] == 200
    assert received[0].get("body") == oversized


# --- Application-level coverage through the real routes ------------------------


def _patch_refresh_seams(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    import openorc.api.routers.workspace_refresh as refresh_router

    monkeypatch.setattr(refresh_router, "get_database_pool", lambda settings: object())

    calls: list[Any] = []

    def _service(pool: Any, submission: Any, *, profile_id: Any, workspace_id: Any) -> Any:
        calls.append((profile_id, workspace_id))
        raise NotFoundError("the addressed subject does not exist in this workspace")

    monkeypatch.setattr(
        github_refresh, "request_workspace_github_refresh_for_owner", _service
    )
    return calls


def _install_auth_seam(monkeypatch: pytest.MonkeyPatch) -> None:
    from openorc.api.dependencies import authentication as authentication_dependency
    from openorc.domain.identity import AuthenticatedPrincipal
    from openorc.domain.ownership import Profile
    from openorc.services.authentication import AuthenticatedUser

    profile = Profile(id=uuid.uuid4(), created_at=_OBSERVED)
    user = AuthenticatedUser(
        principal=AuthenticatedPrincipal(
            user_id=profile.id, expires_at=datetime(2099, 1, 1, tzinfo=UTC)
        ),
        profile=profile,
    )
    monkeypatch.setattr(
        authentication_dependency, "authenticate", lambda pool, verifier, *, token: user
    )
    monkeypatch.setattr(authentication_dependency, "_verifier_for", lambda settings: object())
    monkeypatch.setattr(authentication_dependency, "get_database_pool", lambda settings: object())


_OBSERVED = datetime(2026, 12, 2, 11, 0, 0, tzinfo=UTC)


def test_an_oversized_chunked_request_to_a_body_independent_endpoint_is_refused_before_the_service(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any
) -> None:
    settings = settings_factory(api_max_request_body_bytes=64)
    calls = _patch_refresh_seams(monkeypatch)
    client = TestClient(create_app(settings))
    url = f"/api/v1/workspaces/{uuid.uuid4()}/refresh"

    def chunks() -> Any:
        yield b"a" * 50
        yield b"b" * 50

    response = client.post(url, content=chunks())
    assert response.status_code == 413
    # Exactly one correlated admission refusal: the request ID is attached.
    assert response.headers.get("x-openorc-request-id")
    # The effectful service was never invoked.
    assert calls == []


def test_a_valid_body_is_admitted_and_the_service_is_invoked(
    monkeypatch: pytest.MonkeyPatch, settings_factory: Any
) -> None:
    settings = settings_factory(api_max_request_body_bytes=64)
    calls = _patch_refresh_seams(monkeypatch)
    _install_auth_seam(monkeypatch)
    app = create_app(settings)
    # The patched service never consumes the submitter; the binding exists
    # only so the route's transport composition can build it.
    app.state.operation_submitter = object()
    client = TestClient(app)
    url = f"/api/v1/workspaces/{uuid.uuid4()}/refresh"

    response = client.post(url, content=b"{}", headers={"Authorization": "Bearer t"})
    assert response.status_code == 404
    assert len(calls) == 1


def test_health_is_served_unprotected_outside_the_versioned_namespace(
    settings_factory: Any,
) -> None:
    client = TestClient(create_app(settings_factory()))
    assert client.get("/healthz").status_code == 200

