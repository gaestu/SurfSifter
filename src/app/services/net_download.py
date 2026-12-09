from __future__ import annotations

import hashlib
import os
import platform
import ssl
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
import time
from typing import Any, Callable, Dict, Iterable, List, Optional

import requests
import requests.utils
import truststore
from requests.adapters import HTTPAdapter
from urllib3.connectionpool import HTTPConnectionPool

from core.logging import get_logger
from core.output_paths import safe_name

LOGGER = get_logger(__name__)

# The start of the error of a download whose TLS certificate was not verified
TLS_ERROR_PREFIX = "TLS certificate not verified"


@dataclass
class DownloadRequest:
    item_id: int
    url: str
    dest_path: Path
    domain: str


@dataclass
class DownloadResult:
    item_id: int
    url: str
    dest_path: Optional[Path]
    ok: bool
    status_code: Optional[int]
    bytes_written: int
    sha256: Optional[str]
    md5: Optional[str]  # Added for hash matching
    error: Optional[str]
    duration_s: float
    attempts: int
    content_type: Optional[str]
    # The TLS certificate of the server could not be verified
    tls_error: bool = False


def sanitize_filename(name: str) -> str:
    """One file or folder name from a host name or the file name of a URL.

    Letters, digits, ``-``, ``_`` and ``.`` stay; every other character
    becomes ``_``. The result is one usable name (``core.output_paths.safe_name``):
    never ``.`` or ``..``, no dots at its end, not longer than 200 bytes.
    """
    safe = [c if c.isalnum() or c in {"-", "_", "."} else "_" for c in name]
    return safe_name("".join(safe) or "download", 200)


def _remove_part(path: Path) -> Optional[str]:
    """Remove the file a failed try created; None, or why it is still there."""
    try:
        path.unlink(missing_ok=True)
    except OSError as exc:
        return f"the part file {path.name} could not be removed: {exc}"
    return None


def _with_part(error: str, part_left: Optional[str]) -> str:
    return error if part_left is None else f"{error}; {part_left}"


def _system_ca_files_found() -> bool:
    """
    Whether ``truststore`` finds CA files of the system to load on Linux and
    the other systems that use OpenSSL; True on Windows and macOS, where it
    asks the operating system.

    ``truststore`` reads the CA files at each connection, not when its
    context is made, and without one it loads nothing and raises nothing:
    every certificate would then fail. This asks with the rule of the
    installed ``truststore`` (``truststore._openssl._configure_context``):
    the default paths of OpenSSL (``SSL_CERT_FILE``, ``SSL_CERT_DIR``), or
    else the first of its candidate files that exists. Where that module
    does not have what is used here, the answer is True, as if a store
    were found (``test_net_download_tls`` fails then).
    """
    if platform.system() in ("Windows", "Darwin"):
        return True
    try:
        from truststore import _openssl

        candidates = list(_openssl._CA_FILE_CANDIDATES)
        capath_holds_certs = _openssl._capath_contains_certs
    except (ImportError, AttributeError):
        return True
    defaults = ssl.get_default_verify_paths()
    if defaults.cafile or (defaults.capath and capath_holds_certs(defaults.capath)):
        return True
    return any(os.path.isfile(candidate) for candidate in candidates)


class _VerifiedContexts:
    """
    The SSL contexts of the verified requests of one run.

    A context verifies against the trust store of the system
    (``truststore``). The CA bundle of ``certifi`` is used instead, and
    still verifies, if the context cannot be made, or if on Linux no CA
    file of the system is found (decided once for the run). Then one
    warning is logged for the run, whichever thread comes to it first.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._system_store: Optional[bool] = None
        self._fallback_logged = False

    def _fallback(self, reason: object) -> ssl.SSLContext:
        with self._lock:
            first = not self._fallback_logged
            self._fallback_logged = True
        if first:
            LOGGER.warning(
                "The trust store of the system cannot be used (%s); "
                "TLS certificates are verified against the CA bundle of certifi",
                reason,
            )
        # The bundle as requests finds it (also in a zipped build)
        bundle = requests.utils.extract_zipped_paths(requests.utils.DEFAULT_CA_BUNDLE_PATH)
        return ssl.create_default_context(cafile=bundle)

    def new(self) -> ssl.SSLContext:
        with self._lock:
            if self._system_store is None:
                self._system_store = _system_ca_files_found()
            system_store = self._system_store
        if not system_store:
            return self._fallback("no CA file of the system was found")
        try:
            return truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        except Exception as exc:  # noqa: BLE001
            return self._fallback(exc)


class _TrustStoreAdapter(HTTPAdapter):
    """
    Verifies the certificates of ``https://`` with the SSL context it is
    given, also for a request through a proxy.
    """

    def __init__(self, ssl_context: ssl.SSLContext) -> None:
        self._ssl_context = ssl_context
        super().__init__()

    def init_poolmanager(self, connections: int, maxsize: int, block: bool = False, **pool_kwargs: Any) -> None:
        pool_kwargs["ssl_context"] = self._ssl_context
        super().init_poolmanager(connections, maxsize, block, **pool_kwargs)

    def proxy_manager_for(self, proxy: str, **proxy_kwargs: Any) -> Any:
        proxy_kwargs["ssl_context"] = self._ssl_context
        return super().proxy_manager_for(proxy, **proxy_kwargs)

    def cert_verify(self, conn: Any, url: str, verify: Any, cert: Any) -> None:
        super().cert_verify(conn, url, verify, cert)
        if verify is True and url.lower().startswith("https"):
            # requests names the CA bundle of certifi here; urllib3 would load
            # it into the context, and certifi would be trusted beside the
            # trust store of the system
            conn.ca_certs = None
            conn.ca_cert_dir = None


class _NoInsecureRequestWarning:
    """
    A connection pool for requests without certificate verification that
    does not warn about each of them: ``download_items`` writes one warning
    for the run instead.

    urllib3 2.x warns in ``HTTPSConnectionPool._validate_conn`` with
    ``InsecureRequestWarning``. This is that method without the warning:
    the connection is made early, nothing else is checked there. A filter
    of the ``warnings`` module is not used: it holds for the whole process,
    and its changes made in several threads at once are not safe.

    The copy follows urllib3 2.6.3. ``test_net_download_tls`` compares the
    method of the installed urllib3 with it and fails when it changes.
    """

    def _validate_conn(self, conn: Any) -> None:
        HTTPConnectionPool._validate_conn(self, conn)  # type: ignore[arg-type]
        if conn.is_closed:
            conn.connect()


_quiet_pool_classes: Dict[type, type] = {}
_quiet_pool_classes_lock = threading.Lock()


def _without_insecure_request_warning(manager: Any) -> Any:
    """The pool manager, its ``https`` pools made with ``_NoInsecureRequestWarning``."""
    pool_cls = manager.pool_classes_by_scheme["https"]
    if not issubclass(pool_cls, _NoInsecureRequestWarning):
        with _quiet_pool_classes_lock:
            quiet = _quiet_pool_classes.get(pool_cls)
            if quiet is None:
                # The name of the class it wraps: urllib3 names the pool in
                # its errors, and they reach the audit
                quiet = type(pool_cls.__name__, (_NoInsecureRequestWarning, pool_cls), {})
                quiet.__qualname__ = pool_cls.__qualname__
                _quiet_pool_classes[pool_cls] = quiet
        # A dict of its own: the dict of urllib3 is shared by every manager
        manager.pool_classes_by_scheme = {**manager.pool_classes_by_scheme, "https": quiet}
    return manager


class _UnverifiedAdapter(HTTPAdapter):
    """For the requests sent with ``verify=False``: a plain context, and no warning per request."""

    def init_poolmanager(self, connections: int, maxsize: int, block: bool = False, **pool_kwargs: Any) -> None:
        super().init_poolmanager(connections, maxsize, block, **pool_kwargs)
        _without_insecure_request_warning(self.poolmanager)

    def proxy_manager_for(self, proxy: str, **proxy_kwargs: Any) -> Any:
        return _without_insecure_request_warning(super().proxy_manager_for(proxy, **proxy_kwargs))


def _new_session(verify_tls: bool, contexts: _VerifiedContexts) -> requests.Session:
    """
    A session for one try of one download; a session is not shared between
    threads. Its ``https://`` adapter verifies with the context ``contexts``
    gives (the trust store of the system, or the CA bundle of certifi if the
    context cannot be made or on Linux no CA file of the system is found),
    or (``verify_tls`` False) is the one for unverified requests.
    """
    session = requests.Session()
    try:
        adapter = _TrustStoreAdapter(contexts.new()) if verify_tls else _UnverifiedAdapter()
        session.mount("https://", adapter)
    except BaseException:
        session.close()
        raise
    return session


def _certificate_error(exc: BaseException) -> Optional[ssl.SSLCertVerificationError]:
    """
    The failed certificate verification behind an ``SSLError`` of requests.

    None for every other error, also for an ``SSLError`` with another cause
    (a failed handshake, a protocol or cipher that does not match, an error
    in the stream).
    """
    if not isinstance(exc, requests.exceptions.SSLError):
        return None
    seen = set()
    stack: List[BaseException] = [exc]
    while stack:
        current = stack.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, ssl.SSLCertVerificationError):
            return current
        # urllib3 keeps the cause in .reason (MaxRetryError) or in .args
        for linked in (current.__cause__, current.__context__, getattr(current, "reason", None), *current.args):
            if isinstance(linked, BaseException):
                stack.append(linked)
    return None


def _normalize_content_type(raw: Optional[str]) -> str:
    if not raw:
        return ""
    token = raw.split(";", 1)[0]
    return token.strip().lower()


def _is_allowed_content_type(value: str, allowed: Iterable[str]) -> bool:
    if not allowed:
        return False
    for pattern in allowed:
        token = (pattern or "").strip().lower()
        if not token:
            continue
        if token.endswith("*"):
            prefix = token[:-1]
            if value.startswith(prefix):
                return True
        elif token.endswith("/"):
            if value.startswith(token):
                return True
        elif value == token:
            return True
    return False


def download_items(
    requests_list: Iterable[DownloadRequest],
    *,
    concurrency: int,
    timeout_s: int,
    retries: int,
    max_bytes: int,
    allowed_content_types: List[str],
    progress_cb: Optional[Callable[[int, int, str], None]] = None,
    should_cancel: Optional[Callable[[], bool]] = None,
    verify_tls: bool = True,
) -> List[DownloadResult]:
    """
    Download the requests, ``concurrency`` at a time.

    With ``verify_tls`` (the default) the TLS certificate of an ``https://``
    server is verified against the trust store of the system, or against the
    CA bundle of certifi if a context for the trust store cannot be made or
    on Linux no CA file of the system is found. A certificate that cannot
    be verified ends the download at once (no retry), with ``tls_error``
    set. With ``verify_tls`` False no certificate is verified, also not
    those of the redirects. A run without verification that starts
    downloads writes one warning with their number.
    """
    lock = threading.Lock()
    results: List[DownloadResult] = []
    normalized_allow = [ctype.strip().lower() for ctype in allowed_content_types if ctype and ctype.strip()]
    contexts = _VerifiedContexts()
    unverified_started = [0]

    def report(item_id: int, pct: int, note: str) -> None:
        if progress_cb:
            progress_cb(item_id, pct, note)

    def cancelled() -> bool:
        return bool(should_cancel and should_cancel())

    def worker(req: DownloadRequest) -> DownloadResult:
        if cancelled():
            return DownloadResult(
                item_id=req.item_id,
                url=req.url,
                dest_path=None,
                ok=False,
                status_code=None,
                bytes_written=0,
                sha256=None,
                md5=None,
                error="cancelled",
                duration_s=0.0,
                attempts=0,
                content_type=None,
            )
        attempt = 0
        last_error: Optional[str] = None
        last_status: Optional[int] = None
        last_duration = 0.0
        while attempt <= retries:
            if cancelled():
                return DownloadResult(
                    item_id=req.item_id,
                    url=req.url,
                    dest_path=None,
                    ok=False,
                    status_code=last_status,
                    bytes_written=0,
                    sha256=None,
                    md5=None,
                    error="cancelled",
                    duration_s=last_duration,
                    attempts=attempt,
                    content_type=None,
                )
            attempt += 1
            report(req.item_id, 5, f"Connecting (attempt {attempt})")
            if attempt == 1 and not verify_tls:
                with lock:
                    unverified_started[0] += 1
            start_time = time.perf_counter()
            created = False  # this try created the file at dest_path
            try:
                with _new_session(verify_tls, contexts) as session, session.get(
                    req.url, stream=True, timeout=timeout_s, verify=verify_tls
                ) as resp:
                    status_code = resp.status_code
                    content_type = _normalize_content_type(resp.headers.get("Content-Type"))
                    if not _is_allowed_content_type(content_type, normalized_allow):
                        duration = time.perf_counter() - start_time
                        return DownloadResult(
                            item_id=req.item_id,
                            url=req.url,
                            dest_path=None,
                            ok=False,
                            status_code=status_code,
                            bytes_written=0,
                            sha256=None,
                            md5=None,
                            error=f"Blocked content-type {content_type or 'unknown'}",
                            duration_s=duration,
                            attempts=attempt,
                            content_type=content_type or None,
                        )
                    if status_code >= 500:
                        last_status = status_code
                        raise RuntimeError(f"HTTP {status_code}")
                    if status_code >= 400:
                        duration = time.perf_counter() - start_time
                        return DownloadResult(
                            item_id=req.item_id,
                            url=req.url,
                            dest_path=None,
                            ok=False,
                            status_code=status_code,
                            bytes_written=0,
                            sha256=None,
                            md5=None,
                            error=f"HTTP {status_code}",
                            duration_s=duration,
                            attempts=attempt,
                            content_type=content_type or None,
                        )
                    dest_dir = req.dest_path.parent
                    dest_dir.mkdir(parents=True, exist_ok=True)
                    # Compute both SHA256 and MD5 for hash matching
                    hasher_sha256 = hashlib.sha256()
                    hasher_md5 = hashlib.md5()
                    bytes_written = 0
                    # The file is created, never opened over one that is
                    # there: a file of another download keeps its content
                    try:
                        fh = req.dest_path.open("xb")
                    except FileExistsError:
                        return DownloadResult(
                            item_id=req.item_id,
                            url=req.url,
                            dest_path=None,
                            ok=False,
                            status_code=status_code,
                            bytes_written=0,
                            sha256=None,
                            md5=None,
                            error=f"not written: the file {req.dest_path.name} exists already",
                            duration_s=time.perf_counter() - start_time,
                            attempts=attempt,
                            content_type=content_type or None,
                        )
                    created = True
                    with fh:
                        for chunk in resp.iter_content(chunk_size=8192):
                            if cancelled():
                                fh.close()
                                part_left = _remove_part(req.dest_path)
                                duration = time.perf_counter() - start_time
                                return DownloadResult(
                                    item_id=req.item_id,
                                    url=req.url,
                                    dest_path=None,
                                    ok=False,
                                    status_code=None,
                                    bytes_written=bytes_written,
                                    sha256=None,
                                    md5=None,
                                    error=_with_part("cancelled", part_left),
                                    duration_s=duration,
                                    attempts=attempt,
                                    content_type=content_type or None,
                                )
                            if not chunk:
                                continue
                            bytes_written += len(chunk)
                            if bytes_written > max_bytes:
                                fh.close()
                                part_left = _remove_part(req.dest_path)
                                duration = time.perf_counter() - start_time
                                return DownloadResult(
                                    item_id=req.item_id,
                                    url=req.url,
                                    dest_path=None,
                                    ok=False,
                                    status_code=status_code,
                                    bytes_written=bytes_written,
                                    sha256=None,
                                    md5=None,
                                    error=_with_part(f"size limit exceeded ({max_bytes} bytes)", part_left),
                                    duration_s=duration,
                                    attempts=attempt,
                                    content_type=content_type or None,
                                )
                            fh.write(chunk)
                            hasher_sha256.update(chunk)
                            hasher_md5.update(chunk)
                            pct = min(95, int((bytes_written / max(1, max_bytes)) * 90) + 5)
                            report(req.item_id, pct, "Downloading")
                    duration = time.perf_counter() - start_time
                    if cancelled():
                        part_left = _remove_part(req.dest_path)
                        return DownloadResult(
                            item_id=req.item_id,
                            url=req.url,
                            dest_path=None,
                            ok=False,
                            status_code=None,
                            bytes_written=bytes_written,
                            sha256=None,
                            md5=None,
                            error=_with_part("cancelled", part_left),
                            duration_s=duration,
                            attempts=attempt,
                            content_type=content_type or None,
                        )
                    return DownloadResult(
                        item_id=req.item_id,
                        url=req.url,
                        dest_path=req.dest_path,
                        ok=True,
                        status_code=status_code,
                        bytes_written=bytes_written,
                        sha256=hasher_sha256.hexdigest(),
                        md5=hasher_md5.hexdigest(),
                        error=None,
                        duration_s=duration,
                        attempts=attempt,
                        content_type=content_type or None,
                    )
            except Exception as exc:  # noqa: BLE001
                cert_error = _certificate_error(exc) if verify_tls else None
                if cert_error is not None:
                    # A certificate that is not trusted stays so: no retry
                    part_left = _remove_part(req.dest_path) if created else None
                    return DownloadResult(
                        item_id=req.item_id,
                        url=req.url,
                        dest_path=None,
                        ok=False,
                        status_code=None,
                        bytes_written=0,
                        sha256=None,
                        md5=None,
                        error=_with_part(f"{TLS_ERROR_PREFIX}: {cert_error}", part_left),
                        duration_s=time.perf_counter() - start_time,
                        attempts=attempt,
                        content_type=None,
                        tls_error=True,
                    )
                last_error = str(exc)
                last_duration = time.perf_counter() - start_time
                if created:
                    # A try that failed in the stream leaves no part of a
                    # file. A part that cannot be removed ends the download:
                    # a retry would find the name taken by it.
                    part_left = _remove_part(req.dest_path)
                    if part_left is not None:
                        return DownloadResult(
                            item_id=req.item_id,
                            url=req.url,
                            dest_path=None,
                            ok=False,
                            status_code=last_status,
                            bytes_written=0,
                            sha256=None,
                            md5=None,
                            error=_with_part(last_error, part_left),
                            duration_s=last_duration,
                            attempts=attempt,
                            content_type=None,
                        )
                if cancelled():
                    return DownloadResult(
                        item_id=req.item_id,
                        url=req.url,
                        dest_path=None,
                        ok=False,
                        status_code=last_status,
                        bytes_written=0,
                        sha256=None,
                        md5=None,
                        error="cancelled",
                        duration_s=last_duration,
                        attempts=attempt,
                        content_type=None,
                    )
                if attempt > retries:
                    break
                backoff = min(0.5 * (2 ** (attempt - 1)), 5.0)
                report(req.item_id, 5, f"Retry in {backoff:.1f}s after error: {exc}")
                time.sleep(backoff)
        return DownloadResult(
            item_id=req.item_id,
            url=req.url,
            dest_path=None,
            ok=False,
            status_code=last_status,
            bytes_written=0,
            sha256=None,
            md5=None,
            error=last_error or "download failed",
            duration_s=last_duration,
            attempts=attempt,
            content_type=None,
        )

    try:
        with ThreadPoolExecutor(max_workers=max(1, concurrency)) as executor:
            future_map = {executor.submit(worker, req): req.item_id for req in requests_list}
            for future in as_completed(future_map):
                result = future.result()
                with lock:
                    results.append(result)
                report(result.item_id, 100 if result.ok else 0, "Completed")
    finally:
        started = unverified_started[0]
        if started:
            LOGGER.warning(
                "%d %s started without TLS certificate verification",
                started,
                "download" if started == 1 else "downloads",
            )
    results.sort(key=lambda item: item.item_id)
    return results
