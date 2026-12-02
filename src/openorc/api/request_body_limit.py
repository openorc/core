"""Public /api/v1 request-body admission bound (issue #429).

The baseline transport bound on inbound request bodies for the versioned
public namespace: a configurable maximum (default 1 MiB) enforced on the
**actual received bytes** — chunked and untruthful ``Content-Length`` input
included. A matching declared ``Content-Length`` above the bound is only an
additional fast rejection, never the sole bound.

Admission completes before downstream execution:

- The middleware performs one bounded pre-read of the request body BEFORE
  invoking the inner ASGI app. An oversized body is refused with exactly
  one HTTP 413 and the inner app is never invoked at all — no route
  handler, no effectful application service, and no competing downstream
  response. This guarantees rejection before effectful service invocation
  even for endpoints that never declare (and therefore never consume) a
  request body, such as the Workspace/Repository refresh POSTs.
- An accepted body is replayed to the inner app through a wrapped
  ``receive`` channel: the complete accepted payload is delivered as ONE
  ``http.request`` message, then further ``receive`` calls delegate to the
  original channel, so normal ASGI disconnect signaling is preserved.
  Buffering is a single bounded byte accumulator — memory is bounded by the
  configured limit plus one in-flight chunk regardless of chunk
  fragmentation or empty intermediate messages, never per-message retention.
  The bound is what makes the pre-read safe.
- Scope: only HTTP requests whose path starts with the versioned public
  namespace prefix are protected. Health, the provider webhook ingress
  (its own separate 25 MiB bounded reader and raw signature verification
  are untouched), the OAuth provider callback ingress, and private
  deployment infrastructure keep their existing contracts.

The single 413 response is a transport outcome — a correlated admission
refusal (the correlation middleware sits outside this layer and attaches
the request ID) — never a workflow failure, and it carries no request
content.
"""

from __future__ import annotations

from typing import Final
from urllib.parse import unquote

from starlette.types import ASGIApp, Message, Receive, Scope, Send

__all__ = ["RequestBodyLimitMiddleware"]

# The protected scope: the versioned public client contract (issue #369).
# Every public authenticated route mounts under this prefix; health, the
# provider webhook ingress, the OAuth callback ingress, and private
# deployment infrastructure are deliberately outside it.
_PROTECTED_PREFIX: Final[str] = "/api/v1"

_PAYLOAD_TOO_LARGE_DETAIL: Final[bytes] = (
    b'{"detail": "the request body exceeds the configured maximum size"}'
)


def _decode_path(raw_path: bytes | str) -> str:
    """Decode the ASGI raw path once for the prefix decision."""
    if isinstance(raw_path, bytes):
        return unquote(raw_path.decode("ascii", errors="replace"))
    return unquote(raw_path)


def _declared_length_exceeds(scope: Scope, max_body_bytes: int) -> bool:
    """Fast declared-length rejection — never the sole bound.

    A clean integer ``Content-Length`` above the bound rejects immediately
    without reading; a missing, malformed, or lying declaration is still
    bounded by the streaming pre-read.
    """
    for name, value in scope.get("headers") or []:
        if name.lower() == b"content-length":
            try:
                return int(value) > max_body_bytes
            except ValueError:
                return False
    return False


class RequestBodyLimitMiddleware:
    """Pure ASGI middleware owning the /api/v1 request-body admission bound.

    Constructed with the resolved setting by the application factory and
    added inside the correlation middleware so every 413 refusal still
    carries the canonical request ID.
    """

    def __init__(self, app: ASGIApp, *, max_body_bytes: int) -> None:
        self._app = app
        self._max_body_bytes = max_body_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or not _decode_path(scope.get("raw_path", scope.get("path", ""))).startswith(
                _PROTECTED_PREFIX
            )
        ):
            await self._app(scope, receive, send)
            return
        if _declared_length_exceeds(scope, self._max_body_bytes):
            await _send_payload_too_large(send)
            return
        # The bounded pre-read (issue #429): consume the actual request
        # bytes BEFORE the inner app can run, accumulating the accepted
        # payload into ONE bounded byte buffer — never a per-message list —
        # so retained memory is bounded by the configured limit plus one
        # in-flight chunk regardless of chunk fragmentation or empty
        # intermediate messages.
        buffer = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                # The client went away before admission completed; the ASGI
                # server owns the connection outcome.
                return
            buffer += message.get("body") or b""
            if len(buffer) > self._max_body_bytes:
                await _send_payload_too_large(send)
                return
            if not message.get("more_body", False):
                break
        # Replay the complete accepted body as ONE http.request message,
        # then delegate further receives (e.g. ``http.disconnect``) to the
        # original channel so normal ASGI disconnect signaling is preserved
        # after the replay.
        accepted_body = bytes(buffer)
        replayed = False

        async def receive_with_replay() -> Message:
            nonlocal replayed
            if not replayed:
                replayed = True
                return {"type": "http.request", "body": accepted_body, "more_body": False}
            return await receive()

        await self._app(scope, receive_with_replay, send)


async def _send_payload_too_large(send: Send) -> None:
    """Send the single documented HTTP 413 admission-refusal response."""
    body_length = len(_PAYLOAD_TOO_LARGE_DETAIL)
    await send(
        {
            "type": "http.response.start",
            "status": 413,
            "headers": [
                (b"content-type", b"application/json"),
                (b"content-length", str(body_length).encode("ascii")),
            ],
        }
    )
    await send({"type": "http.response.body", "body": _PAYLOAD_TOO_LARGE_DETAIL})
