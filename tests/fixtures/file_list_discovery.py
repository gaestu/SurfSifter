"""Helpers for tests of file list discovery and of extraction from several partitions.

Directories stand for the partitions of an EWF image: ``PartitionFS`` is a
``MountedFS`` that reports a partition index and EWF paths, and
``patch_open_ewf_partition`` replaces ``core.evidence_fs.open_ewf_partition``
so that it returns the directory of the requested partition.
"""
from __future__ import annotations

import inspect
import re
import sqlite3
from functools import lru_cache
from pathlib import Path
from typing import Callable, Dict, Optional
from unittest.mock import Mock

from core.evidence_fs import MountedFS

EWF_PATHS = [Path("/evidence/image.E01")]

# What marks an extractor package as a user of the file list helpers: the
# shared module, the Chromium helper built on it, and the Safari discovery
# functions.
_USES_FILE_LIST = re.compile(
    r"file_list_discovery|_embedded_discovery|discover_safari_files|discover_storage_files"
)

# Extractors that open their own database connection and ignore the one in
# the run config, with the file that tests their file list handling. The
# tests over all extractors pass the connection in the config and leave them
# out.
OWN_CONNECTION = {
    "cache_firefox": "tests/extractors/browser/firefox/test_cache_file_list_errors.py",
}

# Extractors that query the file list with their own SQL on a connection they
# open from the run config's db_manager, with the file that tests their
# partition handling (#111). They are not file list extractors in the sense
# of the tests over all extractors, which pass the connection in the config.
# Filesystem Images ends a run without a file list or with a file list
# database error as they do (#123); that is tested in
# tests/extractors/media/test_filesystem_images_file_list_errors.py.
PARTITION_HELPERS_ONLY = {
    "filesystem_images": "tests/extractors/media/test_filesystem_images_partitions.py",
}

_CHROME = "Users/A/AppData/Local/Google/Chrome/User Data"
_EDGE = "Users/A/AppData/Local/Microsoft/Edge/User Data"
_FIREFOX = "Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/abcd1234.default-release"
_FIREFOX_LOCAL = "Users/A/AppData/Local/Mozilla/Firefox/Profiles/abcd1234.default-release"
_TOR = "Users/A/Desktop/Tor Browser/Browser/TorBrowser/Data"
_IE = "Users/A/AppData/Local/Microsoft/Windows"
_EDGE_LEGACY = "Users/A/AppData/Local/Packages/Microsoft.MicrosoftEdge_8wekyb3d8bbwe"
_SAFARI = "Users/a/Library"

# Artifacts of every family of the file list extractors, at the paths at which
# their patterns find them (used by the tests over all extractors).
ARTIFACT_PATHS = [
    # Chromium
    f"{_CHROME}/Local State",
    f"{_CHROME}/Default/History",
    f"{_CHROME}/Default/Cookies",
    f"{_CHROME}/Default/Network/Cookies",
    f"{_CHROME}/Default/Bookmarks",
    f"{_CHROME}/Default/Web Data",
    f"{_CHROME}/Default/Login Data",
    f"{_CHROME}/Default/Preferences",
    f"{_CHROME}/Default/Secure Preferences",
    f"{_CHROME}/Default/Favicons",
    f"{_CHROME}/Default/Top Sites",
    f"{_CHROME}/Default/TransportSecurity",
    f"{_CHROME}/Default/Network/TransportSecurity",
    f"{_CHROME}/Default/Media History",
    f"{_CHROME}/Default/Sessions/Session_13300000000000000",
    f"{_CHROME}/Default/Sessions/Tabs_13300000000000000",
    f"{_CHROME}/Default/Current Session",
    f"{_CHROME}/Default/Local Storage/leveldb/000003.log",
    f"{_CHROME}/Default/Session Storage/000003.log",
    f"{_CHROME}/Default/IndexedDB/https_example.com_0.indexeddb.leveldb/000003.log",
    f"{_CHROME}/Default/Sync Data/LevelDB/000003.log",
    f"{_CHROME}/Default/Cache/Cache_Data/index",
    f"{_CHROME}/Default/Cache/Cache_Data/data_0",
    f"{_CHROME}/Default/Service Worker/CacheStorage/abc/def/index",
    f"{_CHROME}/Default/Extensions/aapocclcgogkmnckokdopfmhonfmgoek/1.0_0/manifest.json",
    f"{_EDGE}/Default/History",
    f"{_EDGE}/Default/Network/Cookies",
    # An application with an embedded Chromium (two signals and a debug.log)
    "Users/A/AppData/Roaming/ExampleApp/Network/Cookies",
    "Users/A/AppData/Roaming/ExampleApp/Preferences",
    "Users/A/AppData/Roaming/ExampleApp/debug.log",
    # Firefox and Tor
    f"{_FIREFOX}/places.sqlite",
    f"{_FIREFOX}/cookies.sqlite",
    f"{_FIREFOX}/formhistory.sqlite",
    f"{_FIREFOX}/logins.json",
    f"{_FIREFOX}/key4.db",
    f"{_FIREFOX}/permissions.sqlite",
    f"{_FIREFOX}/content-prefs.sqlite",
    f"{_FIREFOX}/favicons.sqlite",
    f"{_FIREFOX}/sessionstore.jsonlz4",
    f"{_FIREFOX}/sessionstore-backups/recovery.jsonlz4",
    f"{_FIREFOX}/extensions.json",
    f"{_FIREFOX}/addons.json",
    f"{_FIREFOX}/prefs.js",
    f"{_FIREFOX}/compatibility.ini",
    f"{_FIREFOX}/containers.json",
    f"{_FIREFOX}/signedInUser.json",
    f"{_FIREFOX}/SiteSecurityServiceState.txt",
    f"{_FIREFOX}/webappsstore.sqlite",
    f"{_FIREFOX}/storage/default/https+++example.com/ls/data.sqlite",
    f"{_FIREFOX_LOCAL}/cache2/entries/0123456789ABCDEF0123456789ABCDEF01234567",
    f"{_TOR}/Tor/torrc",
    f"{_TOR}/Tor/state",
    f"{_TOR}/Browser/profile.default/places.sqlite",
    # IE / Edge Legacy
    f"{_IE}/WebCache/WebCacheV01.dat",
    f"{_IE}/History/History.IE5/index.dat",
    f"{_IE}/INetCookies/ABCDEFGH.cookie",
    "Users/A/Favorites/Example.url",
    "Users/A/NTUSER.DAT",
    f"{_EDGE_LEGACY}/AC/MicrosoftEdge/User/Default/DataStore/Data/nouser1/120712-0049/DBStore/spartan.edb",
    f"{_EDGE_LEGACY}/AC/MicrosoftEdge/User/Default/Recovery/Active/{{11111111-2222-3333-4444-555555555555}}.dat",
    f"{_EDGE_LEGACY}/AC/#!001/MicrosoftEdge/User/Default/DOMStore/ABCDEFGH/example[1].xml",
    f"{_EDGE_LEGACY}/AC/MicrosoftEdge/Cache/container.dat",
    f"{_EDGE_LEGACY}/AC/MicrosoftEdge/User/Default/ReadingList/0123456789ABCDEF.dat",
    # Safari
    f"{_SAFARI}/Safari/History.db",
    f"{_SAFARI}/Safari/Bookmarks.plist",
    f"{_SAFARI}/Safari/Downloads.plist",
    f"{_SAFARI}/Safari/TopSites.plist",
    f"{_SAFARI}/Safari/LastSession.plist",
    f"{_SAFARI}/Safari/Extensions/Extensions.plist",
    f"{_SAFARI}/Safari/Favicon Cache/favicons.db",
    f"{_SAFARI}/Safari/LocalStorage/https_example.com_0.localstorage",
    f"{_SAFARI}/Cookies/Cookies.binarycookies",
    f"{_SAFARI}/Caches/com.apple.Safari/Cache.db",
    # Jump Lists and Recent Items
    "Users/A/AppData/Roaming/Microsoft/Windows/Recent/AutomaticDestinations/5f7b5f1e01b83767.automaticDestinations-ms",
    "Users/A/AppData/Roaming/Microsoft/Windows/Recent/CustomDestinations/5f7b5f1e01b83767.customDestinations-ms",
    "Users/A/AppData/Roaming/Microsoft/Windows/Recent/report.lnk",
    "Users/A/Desktop/Example.lnk",
    # Registry Reader and DPAPI Decrypt (#93); NTUSER.DAT and Chrome's Local
    # State are listed above
    "Windows/System32/config/SYSTEM",
    "Windows/System32/config/SOFTWARE",
    "Windows/System32/config/SAM",
    "Windows/System32/config/SECURITY",
    "Users/A/AppData/Roaming/Microsoft/Protect/S-1-5-21-1111111111-2222222222-3333333333-1001/"
    "01234567-89ab-cdef-0123-456789abcdef",
    # macOS Plist Reader (#93)
    "System/Library/CoreServices/SystemVersion.plist",
    "Users/a/Library/Preferences/com.apple.finder.plist",
]


_FILE_LIST_QUERY = re.compile(r"\bFROM\s+file_list\b", re.IGNORECASE)

# Texts with which an extractor reports a missing file list or announces a
# search of the open partition. None of them may appear for a database error.
MISSING_FILE_LIST_TEXT = re.compile(
    r"file[_ ]list[^.]*\b(empty|not available|unavailable|not populated)\b"
    r"|no file list"
    r"|falling back"
    r"|filesystem (scan|discovery)"
    r"|single[- ]partition"
    r"|run (the )?'?file[_ ]list",
    re.IGNORECASE,
)


def _uses_file_list(extractor) -> bool:
    package_dir = Path(inspect.getfile(type(extractor))).parent
    return any(
        _USES_FILE_LIST.search(path.read_text(encoding="utf-8"))
        for path in package_dir.rglob("*.py")
    )


@lru_cache(maxsize=1)
def file_list_extractor_names() -> tuple[str, ...]:
    """Names of all registered extractors that use the file list helpers.

    The extractors are found by their source, so a new extractor that uses
    the helpers is covered by the tests over all extractors without a change
    there.
    """
    from extractors.extractor_registry import ExtractorRegistry

    return tuple(sorted(
        extractor.metadata.name
        for extractor in ExtractorRegistry().get_all()
        if _uses_file_list(extractor)
        and extractor.metadata.name not in PARTITION_HELPERS_ONLY
    ))


class PartitionFS(MountedFS):
    """A directory that stands for one partition of an EWF image.

    Paths are read as a plain ``MountedFS`` reads them: like ``PyEwfTskFS``,
    it accepts the absolute paths that ``fls`` writes to the file list (#99).
    """

    def __init__(self, root: Path, partition_index: int, ewf_paths=None) -> None:
        super().__init__(root)
        self._partition_index = partition_index
        self.ewf_paths = ewf_paths
        self.scanned_patterns: list[str] = []
        self.read_paths: list[str] = []
        # (path, metadata address, size) of every listed read (#227)
        self.listed_reads: list[tuple] = []
        self.walked_paths: list[str] = []
        self.closed = False

    @property
    def partition_index(self) -> int:
        return self._partition_index

    @property
    def fs_type(self) -> str:
        return f"fs-of-partition-{self._partition_index}"

    def iter_paths(self, glob_pattern: str):
        self.scanned_patterns.append(glob_pattern)
        error = self.search_error(glob_pattern)
        if error is not None:
            raise error
        return super().iter_paths(glob_pattern)

    def search_paths(self, patterns):
        """The patterns of a search for many patterns are recorded like
        those of ``iter_paths`` (#225). A subclass that makes a search fail
        overrides ``search_error``, for both kinds of search. A pattern
        without ``/`` or with ``**`` is recorded twice: ``MountedFS``
        searches it with ``iter_paths``."""
        patterns = list(patterns)
        self.scanned_patterns.extend(patterns)
        failing = {
            pattern: error
            for pattern in dict.fromkeys(patterns)
            if (error := self.search_error(pattern)) is not None
        }
        search = MountedFS.search_paths(self, [p for p in patterns if p not in failing])
        search.errors.update(failing)
        search.paths = {pattern: search.paths.get(pattern, []) for pattern in patterns}
        return search

    def search_error(self, pattern: str):  # noqa: ARG002
        """The error that ends the search of a pattern, in ``iter_paths`` and in ``search_paths``; None for none."""
        return None

    def open_for_read(self, path: str):
        self.read_paths.append(path)
        return super().open_for_read(path)

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        self.read_paths.append(path)
        return super().open_for_stream(path, chunk_size)

    def open_listed_for_stream(self, path: str, *, metadata_address=None, size=None, chunk_size: int = 65536):
        """A folder reads by path (through ``open_for_stream``, so the path is
        in ``read_paths`` too); what the extractor handed in of the file list
        row is kept in ``listed_reads``."""
        self.listed_reads.append((path, metadata_address, size))
        return super().open_listed_for_stream(
            path, metadata_address=metadata_address, size=size, chunk_size=chunk_size,
        )

    def walk_directory(self, dir_path: str):
        self.walked_paths.append(dir_path)
        return super().walk_directory(dir_path)

    def close(self) -> None:
        self.closed = True


def make_partition_roots(tmp_path: Path, count: int = 2) -> Dict[int, Path]:
    """Create the directories of partitions 1..count."""
    roots = {}
    for index in range(1, count + 1):
        root = tmp_path / f"partition{index}"
        root.mkdir()
        roots[index] = root
    return roots


def patch_open_ewf_partition(monkeypatch, roots: Dict[int, Path], fs_class=PartitionFS) -> Dict[int, PartitionFS]:
    """Replace open_ewf_partition; the returned dict maps partition index -> opened filesystem."""
    opened: Dict[int, PartitionFS] = {}

    def fake_open_ewf_partition(ewf_paths, partition_index=-1):
        fs = fs_class(roots[partition_index], partition_index, ewf_paths)
        opened[partition_index] = fs
        return fs

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
    return opened


def write_file(root: Path, rel_path: str, content: bytes) -> None:
    """Create a file below a partition directory."""
    target = root / rel_path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)


def add_to_file_list(
    conn,
    evidence_id: int,
    path: str,
    partition_index: int,
    inode: Optional[str] = None,
    import_source: Optional[str] = None,
    size_bytes: Optional[int] = None,
) -> None:
    """Add one row to the file list of a real evidence database.

    ``import_source`` is what wrote the row: fls generation writes ``fls``, and
    the CSV import that was removed with #103 wrote ``ftk``, ``encase`` or
    ``generic``. Only a row of ``fls`` with a partition number, an ``inode``
    above 0 and a ``size_bytes`` can be read by its metadata address (#227).
    """
    file_name = path.rsplit("/", 1)[-1]
    extension = "." + file_name.rsplit(".", 1)[-1] if "." in file_name else None
    conn.execute(
        """
        INSERT INTO file_list
        (evidence_id, file_path, file_name, extension, import_source, import_timestamp,
         partition_index, inode, size_bytes)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            evidence_id, path, file_name, extension, import_source,
            "2026-01-01T00:00:00+00:00", partition_index, inode, size_bytes,
        ),
    )
    conn.commit()


def finished_statuses(collector) -> list:
    """The status of every ``finish_run`` call of a mocked statistics collector."""
    return [
        call.kwargs.get("status", call.args[2] if len(call.args) > 2 else "success")
        for call in collector.finish_run.call_args_list
    ]


def mock_callbacks() -> Mock:
    """Extractor callbacks that never cancel."""
    callbacks = Mock()
    callbacks.is_cancelled = Mock(return_value=False)
    return callbacks


def logged_texts(callbacks) -> list[str]:
    """Every text the run passed to on_log, on_error and on_step."""
    texts = []
    for method in (callbacks.on_log, callbacks.on_error, callbacks.on_step):
        for call in method.call_args_list:
            texts.extend(str(arg) for arg in call.args)
    return texts


class FileListFailure:
    """Evidence connection on which queries of the file list can fail.

    Records every query of the file list. ``fail`` decides which of them raise
    ``sqlite3.OperationalError``, or the exception that ``exception`` makes
    (a new one for each query); ``raised`` holds what was raised. All other
    statements, and everything else a connection offers, go to the real
    connection.
    """

    def __init__(
        self,
        conn,
        fail=lambda sql: False,
        error: str = "database is locked",
        exception: Optional[Callable[[], Exception]] = None,
    ) -> None:
        self._conn = conn
        self._fail = fail
        self._error = error
        self._exception = exception
        self.file_list_queries: list[str] = []
        self.raised: list[Exception] = []

    def execute(self, sql, params=()):
        if _FILE_LIST_QUERY.search(sql):
            self.file_list_queries.append(sql)
            if self._fail(sql):
                if self._exception is not None:
                    error = self._exception()
                else:
                    error = sqlite3.OperationalError(self._error)
                self.raised.append(error)
                raise error
        return self._conn.execute(sql, params)

    def __getattr__(self, name):
        return getattr(self._conn, name)

    # "with conn:" looks these up on the class, not through __getattr__
    def __enter__(self):
        return self._conn.__enter__()

    def __exit__(self, *exc_info):
        return self._conn.__exit__(*exc_info)


class QueryRecorder:
    """Connection stand-in that records the queries and can make the n-th one fail."""

    def __init__(self, conn, fail_on_query: Optional[int] = None, error: str = "database is locked"):
        self._conn = conn
        self._fail_on_query = fail_on_query
        self._error = error
        self.queries: list[str] = []

    def execute(self, sql, params=()):
        self.queries.append(sql)
        if self._fail_on_query == len(self.queries):
            raise sqlite3.OperationalError(self._error)
        return self._conn.execute(sql, params)
