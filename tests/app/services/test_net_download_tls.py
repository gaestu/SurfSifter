"""
Downloads verify TLS certificates against the trust store of the system (#183).

A local HTTPS server on 127.0.0.1 serves a certificate signed by a test CA.
The CA and the certificates are made in the test with ``cryptography``; every
file lies below ``tmp_path``. A test that makes the CA trusted points
``SSL_CERT_FILE`` at it (``monkeypatch``, put back after the test): the
OpenSSL defaults that ``truststore`` loads on Linux honour it, the CA bundle
of ``certifi`` does not.
"""
from __future__ import annotations

import datetime
import hashlib
import io
import inspect
import ipaddress
import logging
import socket
import ssl
import sys
import textwrap
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Iterator, List

import pytest
import requests
import truststore
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from urllib3.exceptions import InsecureRequestWarning, MaxRetryError
from urllib3.exceptions import SSLError as Urllib3SSLError

from app.services import net_download
from app.services.net_download import DownloadRequest, download_items

BODY = b"\x89PNG\r\n\x1a\n" + b"p" * 5000
LOGGER_NAME = "surfsifter.app.services.net_download"
UNVERIFIED_LINE = "without TLS certificate verification"


# ---------------------------------------------------------------- certificates
def _name(common_name: str) -> x509.Name:
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _make_ca(folder: Path):
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name("SurfSifter Test CA"))
        .issuer_name(_name("SurfSifter Test CA"))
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
    path = folder / "test_ca.pem"
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return key, cert, path


def _make_server_cert(folder: Path, ca_key, ca_cert, names: List[x509.GeneralName]) -> tuple[Path, Path]:
    key = ec.generate_private_key(ec.SECP256R1())
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(_name("test server"))
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName(names), critical=False)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([x509.oid.ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()), critical=False
        )
        .sign(ca_key, hashes.SHA256())
    )
    cert_path = folder / "server.pem"
    key_path = folder / "server.key"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return cert_path, key_path


# ---------------------------------------------------------------- server
class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:  # noqa: N802
        if self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/file.png")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "image/png")
        self.send_header("Content-Length", str(len(BODY)))
        self.end_headers()
        self.wfile.write(BODY)

    def log_message(self, *args) -> None:  # the test output stays quiet
        pass


class _Server(ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address) -> None:
        # A client that rejects the certificate ends the handshake
        pass


class _Site:
    def __init__(self, folder: Path, ca_key, ca_cert, names: List[x509.GeneralName]) -> None:
        cert_path, key_path = _make_server_cert(folder, ca_key, ca_cert, names)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert_path, key_path)
        self.server = _Server(("127.0.0.1", 0), _Handler)
        self.server.socket = context.wrap_socket(
            self.server.socket, server_side=True, do_handshake_on_connect=False
        )
        self.port = self.server.server_address[1]
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def url(self, path: str = "/file.png") -> str:
        return f"https://127.0.0.1:{self.port}{path}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=5)


@pytest.fixture
def test_ca(tmp_path: Path):
    folder = tmp_path / "pki"
    folder.mkdir()
    return (folder, *_make_ca(folder))


@pytest.fixture
def site(test_ca) -> Iterator[_Site]:
    """A server whose certificate the test CA signed for 127.0.0.1."""
    folder, ca_key, ca_cert, _ = test_ca
    served = _Site(folder, ca_key, ca_cert, [x509.IPAddress(ipaddress.ip_address("127.0.0.1"))])
    yield served
    served.close()


@pytest.fixture
def trusted_ca(test_ca, monkeypatch) -> Path:
    """The test CA, trusted by the OpenSSL defaults of this test (not by certifi)."""
    if sys.platform != "linux":
        pytest.skip("truststore reads SSL_CERT_FILE through OpenSSL on Linux only")
    ca_path = test_ca[3]
    monkeypatch.setenv("SSL_CERT_FILE", str(ca_path))
    return ca_path


@pytest.fixture(autouse=True)
def _no_ca_bundle_of_the_environment(monkeypatch) -> None:
    for name in ("REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def no_sleep(monkeypatch) -> List[float]:
    slept: List[float] = []
    monkeypatch.setattr("app.services.net_download.time.sleep", slept.append)
    return slept


def _download(urls: List[str], folder: Path, **kwargs):
    folder.mkdir(exist_ok=True)
    requests_list = [
        DownloadRequest(item_id=index, url=url, dest_path=folder / f"file{index}.png", domain="127.0.0.1")
        for index, url in enumerate(urls, start=1)
    ]
    options = dict(concurrency=2, timeout_s=10, retries=2, max_bytes=1024 * 1024, allowed_content_types=["image/"])
    options.update(kwargs)
    return download_items(requests_list, **options)


def _unverified_lines(caplog) -> List[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.name == LOGGER_NAME and UNVERIFIED_LINE in record.getMessage()
    ]


# ---------------------------------------------------------------- verified (default)
def test_a_certificate_of_an_untrusted_ca_fails_at_once_and_leaves_no_file(site, tmp_path, no_sleep) -> None:
    folder = tmp_path / "downloads"
    (result,) = _download([site.url()], folder)

    assert not result.ok
    assert result.tls_error is True
    assert result.error.startswith("TLS certificate not verified: ")
    assert "certificate verify failed" in result.error
    assert result.attempts == 1 and no_sleep == []
    assert result.status_code is None and result.dest_path is None
    assert list(folder.iterdir()) == []


def test_a_ca_trusted_by_the_system_store_is_trusted(site, trusted_ca, tmp_path, caplog) -> None:
    caplog.set_level(logging.WARNING)
    (result,) = _download([site.url()], tmp_path / "downloads")

    assert result.ok and not result.tls_error
    assert result.dest_path.read_bytes() == BODY
    assert result.sha256 == hashlib.sha256(BODY).hexdigest()
    assert _unverified_lines(caplog) == []
    assert _fallback_lines(caplog) == []


def test_certifi_alone_does_not_trust_the_ca_that_the_download_trusts(site, trusted_ca) -> None:
    """What requests does by itself: the verified path above is not that of certifi."""
    with pytest.raises(requests.exceptions.SSLError):
        requests.get(site.url(), timeout=10)


def test_the_bundle_of_certifi_is_not_added_to_the_trust_store(site, test_ca, tmp_path, monkeypatch, no_sleep) -> None:
    """requests names its certifi bundle for every verified request; the trust store alone decides."""
    monkeypatch.setattr(requests.adapters, "DEFAULT_CA_BUNDLE_PATH", str(test_ca[3]))
    (result,) = _download([site.url()], tmp_path / "downloads")
    assert result.tls_error and result.attempts == 1


def test_the_target_of_a_redirect_is_verified_with_the_trust_store(site, trusted_ca, tmp_path) -> None:
    (result,) = _download([site.url("/redirect")], tmp_path / "downloads")
    assert result.ok and result.dest_path.read_bytes() == BODY


def test_the_verified_path_uses_a_truststore_context(site, trusted_ca, tmp_path, monkeypatch) -> None:
    made = []

    class Spy(truststore.SSLContext):
        def __init__(self, protocol):  # noqa: ANN001
            made.append(protocol)
            super().__init__(protocol)

    monkeypatch.setattr(net_download.truststore, "SSLContext", Spy)
    (result,) = _download([site.url()], tmp_path / "downloads")

    assert result.ok
    assert made == [ssl.PROTOCOL_TLS_CLIENT]


def test_a_certificate_for_another_host_fails(test_ca, trusted_ca, tmp_path, no_sleep) -> None:
    folder, ca_key, ca_cert, _ = test_ca
    other = _Site(folder, ca_key, ca_cert, [x509.DNSName("other.test")])
    try:
        (result,) = _download([other.url()], tmp_path / "downloads")
    finally:
        other.close()

    assert result.tls_error and result.attempts == 1
    assert result.error.startswith("TLS certificate not verified: ")
    assert "mismatch" in result.error


# ---------------------------------------------------------------- fallback to certifi
def _no_truststore(monkeypatch) -> None:
    def refused(protocol):  # noqa: ANN001
        raise OSError("no trust store here")

    monkeypatch.setattr(net_download.truststore, "SSLContext", refused)


def _fallback_lines(caplog) -> List[str]:
    return [
        record.getMessage() for record in caplog.records
        if record.name == LOGGER_NAME and "CA bundle of certifi" in record.getMessage()
    ]


def test_without_a_trust_store_context_certifi_still_verifies(site, tmp_path, monkeypatch, caplog, no_sleep) -> None:
    _no_truststore(monkeypatch)
    caplog.set_level(logging.WARNING)

    results = _download([site.url(), site.url(), site.url()], tmp_path / "downloads", concurrency=3)

    assert all(result.tls_error and result.attempts == 1 for result in results)
    assert len(_fallback_lines(caplog)) == 1


def test_without_a_trust_store_context_the_certifi_bundle_is_used(site, test_ca, tmp_path, monkeypatch, caplog) -> None:
    _no_truststore(monkeypatch)
    # The CA bundle of certifi, here the test CA alone
    monkeypatch.setattr(requests.utils, "DEFAULT_CA_BUNDLE_PATH", str(test_ca[3]))
    caplog.set_level(logging.WARNING)

    results = _download([site.url(), site.url()], tmp_path / "downloads", concurrency=2)

    assert all(result.ok for result in results)
    assert _fallback_lines(caplog) == [
        "The trust store of the system cannot be used (no trust store here); "
        "TLS certificates are verified against the CA bundle of certifi"
    ]


# ---------------------------------------------------------------- without verification
def test_without_verification_the_download_succeeds_with_one_warning(site, tmp_path, caplog, recwarn) -> None:
    caplog.set_level(logging.WARNING)
    folder = tmp_path / "downloads"

    results = _download([site.url(), site.url("/redirect")], folder, verify_tls=False)

    for result in results:
        assert result.ok and not result.tls_error
        assert result.dest_path.read_bytes() == BODY
        assert result.sha256 == hashlib.sha256(BODY).hexdigest()
        assert result.md5 == hashlib.md5(BODY).hexdigest()
        assert result.bytes_written == len(BODY)
    assert _unverified_lines(caplog) == ["2 downloads started without TLS certificate verification"]
    assert [w for w in recwarn if issubclass(w.category, InsecureRequestWarning)] == []


def test_one_download_without_verification_is_counted_in_the_singular(site, tmp_path, caplog) -> None:
    caplog.set_level(logging.WARNING)
    (result,) = _download([site.url()], tmp_path / "downloads", verify_tls=False)
    assert result.ok
    assert _unverified_lines(caplog) == ["1 download started without TLS certificate verification"]


def test_a_verified_run_writes_no_unverified_line(site, tmp_path, caplog, no_sleep) -> None:
    caplog.set_level(logging.WARNING)
    _download([site.url()], tmp_path / "downloads")
    assert _unverified_lines(caplog) == []


# ---------------------------------------------------------------- other TLS errors
def _ssl_error(cause: BaseException) -> requests.exceptions.SSLError:
    """An SSLError of requests as its adapter raises it."""
    inner = Urllib3SSLError(cause)
    inner.__cause__ = cause
    return requests.exceptions.SSLError(MaxRetryError(None, "/file.png", reason=inner))


def test_only_a_failed_verification_is_a_certificate_error() -> None:
    verify = ssl.SSLCertVerificationError(1, "[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed")
    assert net_download._certificate_error(_ssl_error(verify)) is verify
    assert net_download._certificate_error(_ssl_error(ssl.SSLError(1, "[SSL: SSLV3_ALERT_HANDSHAKE_FAILURE]"))) is None
    assert net_download._certificate_error(requests.exceptions.ConnectionError("reset")) is None


class _Response:
    """A response whose stream breaks off with an SSL error after the first chunk."""

    status_code = 200
    headers = {"Content-Type": "image/png"}

    def __init__(self) -> None:
        self._buffer = io.BytesIO(BODY)

    def iter_content(self, chunk_size: int = 8192):
        yield self._buffer.read(100)
        raise requests.exceptions.SSLError("decryption failed or bad record mac")

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        pass


@pytest.mark.parametrize("verify_tls", [True, False])
def test_an_ssl_error_in_the_stream_is_retried_and_removes_the_part(tmp_path, monkeypatch, no_sleep, verify_tls) -> None:
    calls = []

    def get(self, url, **kwargs):  # noqa: ANN001
        calls.append(kwargs["verify"])
        return _Response()

    monkeypatch.setattr(requests.Session, "get", get)
    folder = tmp_path / "downloads"
    (result,) = _download(["https://127.0.0.1:1/file.png"], folder, verify_tls=verify_tls)

    assert calls == [verify_tls] * 3 and result.attempts == 3
    assert not result.ok and not result.tls_error
    assert result.error == "decryption failed or bad record mac"
    assert list(folder.iterdir()) == []


def test_an_ssl_error_without_verification_is_not_a_certificate_error(tmp_path, monkeypatch, no_sleep) -> None:
    """With verify_tls False no certificate is checked: the error is not reported as one."""

    def get(self, url, **kwargs):  # noqa: ANN001
        raise _ssl_error(ssl.SSLError(1, "[SSL: WRONG_VERSION_NUMBER] wrong version number"))

    monkeypatch.setattr(requests.Session, "get", get)
    (result,) = _download(["https://127.0.0.1:1/file.png"], tmp_path / "downloads", verify_tls=False)

    assert not result.tls_error and result.attempts == 3
    assert not result.error.startswith("TLS certificate not verified")


# ---------------------------------------------------------------- the source
def test_inject_into_ssl_is_not_called() -> None:
    """truststore.inject_into_ssl changes the ssl module for the whole process."""
    src = Path(net_download.__file__).parents[2]
    found = [
        str(path.relative_to(src)) for path in src.rglob("*.py")
        if "inject_into_ssl" in path.read_text(encoding="utf-8")
    ]
    assert found == []


# ---------------------------------------------------------------- through a proxy (HTTPS_PROXY)
def test_a_proxied_request_keeps_the_trust_store_context() -> None:
    context = truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    adapter = net_download._TrustStoreAdapter(context)
    try:
        assert adapter.poolmanager.connection_pool_kw["ssl_context"] is context
        manager = adapter.proxy_manager_for("http://127.0.0.1:3128")
        assert manager.connection_pool_kw["ssl_context"] is context
    finally:
        adapter.close()


def test_a_proxied_unverified_request_does_not_warn_per_request() -> None:
    import urllib3.poolmanager

    shared = dict(urllib3.poolmanager.pool_classes_by_scheme)
    adapter = net_download._UnverifiedAdapter()
    try:
        for manager in (adapter.poolmanager, adapter.proxy_manager_for("http://127.0.0.1:3128")):
            assert issubclass(manager.pool_classes_by_scheme["https"], net_download._NoInsecureRequestWarning)
        # The pool classes of urllib3 that every other manager uses stay as they are
        assert urllib3.poolmanager.pool_classes_by_scheme == shared
    finally:
        adapter.close()



# ---------------------------------------------------------------- no CA file of the system
NO_STORE_LINE = (
    "The trust store of the system cannot be used (no CA file of the system was found); "
    "TLS certificates are verified against the CA bundle of certifi"
)


@pytest.fixture
def no_system_ca_files(tmp_path, monkeypatch) -> None:
    """OpenSSL defaults and the candidate files of truststore all point at nothing."""
    if sys.platform != "linux":
        pytest.skip("the CA files of the system are probed on Linux")
    from truststore import _openssl

    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "missing" / "cert.pem"))
    monkeypatch.setenv("SSL_CERT_DIR", str(tmp_path / "missing" / "certs"))
    monkeypatch.setattr(_openssl, "_CA_FILE_CANDIDATES", [str(tmp_path / "missing" / "bundle.pem")])


def test_without_ca_files_of_the_system_certifi_verifies_with_one_warning(
    site, no_system_ca_files, tmp_path, caplog, no_sleep
) -> None:
    caplog.set_level(logging.WARNING)
    results = _download([site.url(), site.url(), site.url()], tmp_path / "downloads", concurrency=3)

    assert all(result.tls_error and result.attempts == 1 for result in results)
    assert _fallback_lines(caplog) == [NO_STORE_LINE]


def test_without_ca_files_of_the_system_the_certifi_bundle_is_used(
    site, test_ca, no_system_ca_files, tmp_path, monkeypatch, caplog
) -> None:
    monkeypatch.setattr(requests.utils, "DEFAULT_CA_BUNDLE_PATH", str(test_ca[3]))
    caplog.set_level(logging.WARNING)
    results = _download([site.url(), site.url()], tmp_path / "downloads", concurrency=2)

    assert all(result.ok for result in results)
    assert _fallback_lines(caplog) == [NO_STORE_LINE]


def test_a_candidate_file_of_truststore_is_a_store(site, test_ca, no_system_ca_files, tmp_path, monkeypatch, caplog) -> None:
    """The OpenSSL defaults miss and a candidate file is there, as in the frozen build: no fallback."""
    from truststore import _openssl

    monkeypatch.setattr(_openssl, "_CA_FILE_CANDIDATES", [str(tmp_path / "missing.pem"), str(test_ca[3])])
    caplog.set_level(logging.WARNING)
    (result,) = _download([site.url()], tmp_path / "downloads")

    assert result.ok
    assert _fallback_lines(caplog) == []


def test_the_probe_follows_the_rule_of_the_installed_truststore() -> None:
    """What _system_ca_files_found uses of truststore._openssl is still there and still its rule."""
    from truststore import _openssl

    assert isinstance(_openssl._CA_FILE_CANDIDATES, list) and _openssl._CA_FILE_CANDIDATES
    assert callable(_openssl._capath_contains_certs)
    rule = inspect.getsource(_openssl._configure_context)
    for part in ("ssl.get_default_verify_paths()", "defaults.cafile", "_capath_contains_certs(defaults.capath)",
                 "for cafile in _CA_FILE_CANDIDATES", "os.path.isfile(cafile)"):
        assert part in rule


# ---------------------------------------------------------------- the generated pool class
def test_the_error_of_an_unverified_download_names_the_pool_of_urllib3(tmp_path, no_sleep) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    # Nothing listens on the port now
    (result,) = _download([f"https://127.0.0.1:{port}/file.png"], tmp_path / "downloads", verify_tls=False, retries=0)

    assert not result.ok
    assert "HTTPSConnectionPool(host='127.0.0.1'" in result.error
    assert "Quiet" not in result.error


# ---------------------------------------------------------------- the copy of urllib3
URLLIB3_VALIDATE_CONN = '''def _validate_conn(self, conn: BaseHTTPConnection) -> None:
    """
    Called right before a request is made, after the socket is created.
    """
    super()._validate_conn(conn)

    # Force connect early to allow us to validate the connection.
    if conn.is_closed:
        conn.connect()

    # TODO revise this, see https://github.com/urllib3/urllib3/issues/2791
    if not conn.is_verified and not conn.proxy_is_verified:
        warnings.warn(
            (
                f"Unverified HTTPS request is being made to host '{conn.host}'. "
                "Adding certificate verification is strongly advised. See: "
                "https://urllib3.readthedocs.io/en/latest/advanced-usage.html"
                "#tls-warnings"
            ),
            InsecureRequestWarning,
        )
'''


def test_the_method_net_download_copies_is_that_of_the_installed_urllib3() -> None:
    """_NoInsecureRequestWarning._validate_conn is this method without its warning (urllib3 2.6.3)."""
    import urllib3
    from urllib3.connectionpool import HTTPSConnectionPool

    assert urllib3.__version__.split(".")[0] == "2"
    assert textwrap.dedent(inspect.getsource(HTTPSConnectionPool._validate_conn)) == URLLIB3_VALIDATE_CONN
