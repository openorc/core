"""Controlled local TLS webhook receiver fixture (issue #551 tests).

An in-process HTTPS server on loopback with a generated self-signed
certificate for a fixed test hostname. Tests aim the outbound boundary at
``https://<hostname>:<port>/...`` with a fake resolver answering the
loopback address and a **test-scoped** relaxation of the delivery policy;
the boundary's runtime constructor has no policy hook. The receiver
records every request (path, headers, body) and scripts its response
behavior per test.
"""

from __future__ import annotations

import datetime
import json
import ssl
import threading
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

RECEIVER_HOSTNAME = "webhook-receiver.test"


class RecordedRequest:
    """One recorded receiver request (path, lowercase headers, exact body)."""

    def __init__(self, path: str, headers: dict[str, str], body: bytes) -> None:
        self.path = path
        self.headers = headers
        self.body = body


# A behavior receives the handler and the recorded request and writes the
# response itself (full control over status, body, pacing).
Behavior = Callable[[BaseHTTPRequestHandler, RecordedRequest], None]


class _Handler(BaseHTTPRequestHandler):
    behavior: Behavior | None = None
    requests: list[RecordedRequest] = []

    def do_POST(self) -> None:  # noqa: N802 (stdlib interface)
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        request = RecordedRequest(
            self.path,
            {key.lower(): value for key, value in self.headers.items()},
            body,
        )
        type(self).requests.append(request)
        behavior = type(self).behavior
        if behavior is None:
            self.send_response(500)
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        behavior(self, request)

    def log_message(self, *args: Any) -> None:  # silence the fixture
        return


class McpWebhookReceiver:
    """The TLS-terminating loopback receiver used by the boundary tests."""

    def __init__(self, hostname: str = RECEIVER_HOSTNAME) -> None:
        self._hostname = hostname
        self._certificate_pem, key_pem = _generate_certificate(hostname)
        cert_pem = self._certificate_pem
        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        import tempfile

        with (
            tempfile.NamedTemporaryFile(suffix=".pem") as cert_file,
            tempfile.NamedTemporaryFile(suffix=".pem") as key_file,
        ):
            cert_file.write(cert_pem)
            cert_file.flush()
            key_file.write(key_pem)
            key_file.flush()
            context.load_cert_chain(cert_file.name, key_file.name)
        self._server.socket = context.wrap_socket(self._server.socket, server_side=True)
        _Handler.behavior = None
        _Handler.requests = []
        # A short poll interval keeps shutdown() deterministic: the default
        # 0.5-second poll would otherwise add up to 0.5s of pure teardown
        # latency to every fixture that stops the receiver.
        self._thread = threading.Thread(
            target=self._server.serve_forever,
            kwargs={"poll_interval": 0.01},
            daemon=True,
        )
        self._thread.start()

    def certificate_pem(self) -> bytes:
        """The exact certificate the receiver presents (for the test trust store)."""
        return self._certificate_pem

    @property
    def port(self) -> int:
        return self._server.server_address[1]

    @property
    def hostname(self) -> str:
        return self._hostname

    def url(self, path: str = "/callback") -> str:
        return f"https://{self._hostname}:{self.port}{path}"

    def requests(self) -> list[RecordedRequest]:
        return list(_Handler.requests)

    def set_behavior(self, behavior: Behavior | None) -> None:
        _Handler.behavior = behavior

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)


def echo_challenge(handler: BaseHTTPRequestHandler, request: RecordedRequest) -> None:
    """Answer 200 with the received challenge echoed back (the receiver contract)."""
    payload = json.loads(request.body)
    body = json.dumps({"type": "verification", "challenge": payload.get("challenge")}).encode(
        "utf-8"
    )
    handler.send_response(200)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def trickle_headers(interval: float) -> Behavior:
    """Trickle the status line and headers one byte at a time, forever."""

    def behavior(handler: BaseHTTPRequestHandler, _request: RecordedRequest) -> None:
        stream = b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 4\r\n\r\n"
        while True:
            for byte in stream:
                handler.wfile.write(bytes([byte]))
                handler.wfile.flush()
                time.sleep(interval)

    return behavior


def fixed_response(status: int, body: bytes) -> Behavior:
    """Answer one fixed status and body."""

    def behavior(handler: BaseHTTPRequestHandler, _request: RecordedRequest) -> None:
        handler.send_response(status)
        handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        handler.wfile.write(body)

    return behavior


def stall(seconds: float) -> Behavior:
    """Accept, receive, then stall before answering (deadline probe)."""

    def behavior(handler: BaseHTTPRequestHandler, _request: RecordedRequest) -> None:
        time.sleep(seconds)
        handler.send_response(200)
        handler.send_header("Content-Length", "2")
        handler.end_headers()
        handler.wfile.write(b"ok")

    return behavior


def partial_headers(seconds: float) -> Behavior:
    """Send only a fragment of the status line, then stall (slow-header probe)."""

    def behavior(handler: BaseHTTPRequestHandler, _request: RecordedRequest) -> None:
        handler.wfile.write(b"HTTP/1.1 200 O")
        handler.wfile.flush()
        time.sleep(seconds)
        handler.close_connection = True

    return behavior


def trickle(interval: float, chunk: int = 64) -> Behavior:
    """Answer headers, then trickle body bytes forever (budget probe)."""

    def behavior(handler: BaseHTTPRequestHandler, _request: RecordedRequest) -> None:
        handler.send_response(200)
        handler.send_header("Content-Length", str(chunk * 10_000))
        handler.end_headers()
        for _ in range(10_000):
            handler.wfile.write(b"x" * chunk)
            handler.wfile.flush()
            time.sleep(interval)

    return behavior


def _generate_certificate(hostname: str) -> tuple[bytes, bytes]:
    """Generate a self-signed PEM certificate/key pair for the fixture hostname."""
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, hostname)])
    now = datetime.datetime.now(datetime.UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName(hostname)]),
            critical=False,
        )
        .add_extension(
            x509.BasicConstraints(ca=True, path_length=None),
            critical=True,
        )
        .sign(key, hashes.SHA256())
    )
    return (
        certificate.public_bytes(serialization.Encoding.PEM),
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ),
    )
