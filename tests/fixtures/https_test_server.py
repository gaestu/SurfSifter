"""Local HTTPS servers with certificates of test CAs, for tests of TLS trust.

Every CA and certificate is made in the test with ``cryptography`` and lives
for two days; the keys never leave the folder the test passes in (below its
``tmp_path``). The servers listen on 127.0.0.1 only.

    with https_server(folder, ca) as server:
        server.url("/")            # https://127.0.0.1:<port>/
        server.fingerprint         # SHA-256 of the server certificate, hex

A page can pull a picture from another server, for a test of a resource whose
certificate is not trusted: directly (``/with-resource?<port>``) or through a
redirect of its own server (``/with-redirected-resource?<port>``). ``/to-blob``
is a page that, with JavaScript, moves the view to a page it made itself (a
``blob:`` address; its title is ``BLOB_PAGE_TITLE``); ``/to-blob-in-sandbox``
is the same page sent with ``Content-Security-Policy: sandbox``, so the page
it makes has the address ``blob:null/<id>``. ``requests`` of a server lists
the paths it was asked for.
"""
from __future__ import annotations

import datetime
import ipaddress
import ssl
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Iterator, Optional

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

__all__ = [
    "TestCa", "TestServer", "make_ca", "https_server", "http_server", "PAGE_TITLE", "BLOB_PAGE_TITLE",
]

PAGE_TITLE = "page of the test server"
BLOB_PAGE_TITLE = "page made by the page"

_TO_BLOB_PAGE = (
    "<html><head><title>start</title></head><body><script>"
    "var made = new Blob(['<html><head><title>" + BLOB_PAGE_TITLE + "</title></head>"
    "<body>made by the page</body></html>'], {type: 'text/html'});"
    "location.href = URL.createObjectURL(made);"
    "</script></body></html>"
)

# The smallest PNG: one transparent pixel
_PNG = bytes.fromhex(
    "89504e470d0a1a0a0000000d49484452000000010000000108060000001f15c489"
    "0000000b49444154789c6360000200000500017a5eab3f0000000049454e44ae426082"
)


def _name(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


@dataclass
class TestCa:
    """A certificate authority made for one test."""

    __test__ = False  # not a test class

    name: str
    key: ec.EllipticCurvePrivateKey
    certificate: x509.Certificate

    @property
    def pem(self) -> bytes:
        return self.certificate.public_bytes(serialization.Encoding.PEM)


def make_ca(name: str) -> TestCa:
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(_name(name))
        .issuer_name(_name(name))
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True, content_commitment=False, key_encipherment=False,
                data_encipherment=False, key_agreement=False, key_cert_sign=True, crl_sign=True,
                encipher_only=False, decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .sign(key, hashes.SHA256())
    )
    return TestCa(name=name, key=key, certificate=certificate)


def _server_certificate(folder: Path, ca: TestCa, subject: str) -> tuple[Path, Path, x509.Certificate]:
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.timezone.utc)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(_name(subject))
        .issuer_name(ca.certificate.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([
                x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                x509.DNSName("localhost"),
            ]),
            critical=False,
        )
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca.key.public_key()), critical=False
        )
        .sign(ca.key, hashes.SHA256())
    )
    folder.mkdir(parents=True, exist_ok=True)
    certificate_path = folder / f"{subject}.pem"
    key_path = folder / f"{subject}.key"
    certificate_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return certificate_path, key_path, certificate


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802 (name of the base class)
        self.server.requests.append(self.path)
        if self.path.startswith("/picture.png"):
            self._send(_PNG, "image/png")
            return
        if self.path.startswith("/redirect?"):
            port = int(self.path.split("?", 1)[1])
            self.send_response(302)
            self.send_header("Location", f"https://127.0.0.1:{port:d}/picture.png")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path.startswith("/to-blob-in-sandbox"):
            self._send(
                _TO_BLOB_PAGE.encode("utf-8"), "text/html; charset=utf-8",
                {"Content-Security-Policy": "sandbox allow-scripts allow-top-navigation"},
            )
            return
        if self.path.startswith("/to-blob"):
            self._send(_TO_BLOB_PAGE.encode("utf-8"), "text/html; charset=utf-8")
            return
        resource = ""
        if self.path.startswith("/with-resource?"):
            port = int(self.path.split("?", 1)[1])
            resource = f'<img src="https://127.0.0.1:{port:d}/picture.png">'
        elif self.path.startswith("/with-redirected-resource?"):
            port = int(self.path.split("?", 1)[1])
            resource = f'<img src="/redirect?{port:d}">'
        page = (
            f"<html><head><title>{PAGE_TITLE}</title></head>"
            f"<body><p>hello</p>{resource}</body></html>"
        )
        self._send(page.encode("utf-8"), "text/html; charset=utf-8")

    def _send(self, body: bytes, content_type: str, headers: Optional[dict] = None) -> None:
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_args) -> None:  # the server writes no log
        pass


class _QuietServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        # The paths of the requests that were answered, in their order
        self.requests: list[str] = []

    def handle_error(self, request, client_address) -> None:
        # A client that does not trust the certificate ends the handshake:
        # expected in these tests, and nothing for the output of the run
        pass


@dataclass
class TestServer:
    """A running test server."""

    __test__ = False  # not a test class

    scheme: str
    port: int
    # The paths this server was asked for (the list of the running server)
    requests: list
    # SHA-256 fingerprint of the server certificate as 64 hex digits; None for http
    fingerprint: Optional[str] = None
    subject: Optional[str] = None
    issuer: Optional[str] = None

    @property
    def host(self) -> str:
        return "127.0.0.1"

    def url(self, path: str = "/") -> str:
        return f"{self.scheme}://127.0.0.1:{self.port:d}{path}"


@contextmanager
def _serving(server: _QuietServer) -> Iterator[None]:
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@contextmanager
def https_server(folder: Path, ca: TestCa, subject: str = "test server") -> Iterator[TestServer]:
    """Serve on 127.0.0.1 with a certificate signed by ``ca``."""
    certificate_path, key_path, certificate = _server_certificate(folder, ca, subject)
    server = _QuietServer(("127.0.0.1", 0), _Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate_path, key_path)
    server.socket = context.wrap_socket(server.socket, server_side=True)
    with _serving(server):
        yield TestServer(
            scheme="https",
            port=server.server_address[1],
            requests=server.requests,
            fingerprint=certificate.fingerprint(hashes.SHA256()).hex(),
            subject=subject,
            issuer=ca.name,
        )


@contextmanager
def http_server() -> Iterator[TestServer]:
    """Serve the same pages on 127.0.0.1 without TLS."""
    server = _QuietServer(("127.0.0.1", 0), _Handler)
    with _serving(server):
        yield TestServer(scheme="http", port=server.server_address[1], requests=server.requests)
