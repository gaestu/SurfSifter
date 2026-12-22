"""
Database connection manager.

This module provides:
- DatabaseManager: Connection pooling for case/evidence databases
- slugify_label: Convert evidence labels to filesystem-friendly slugs
- ensure_case_structure: Create standard case folder structure
- find_case_database: Locate case database file

Extracted from db_manager.py during database refactor.
"""
from __future__ import annotations

import os
import re
import sqlite3
import threading
import weakref
from pathlib import Path
from typing import Dict, Optional, Set, Tuple

from .connection import HoldingConnection, init_db, migrate
from .helpers.url_search_index import ensure_url_search_index
from core.audit_logging import EvidenceRemovedError
from core.logging import get_logger

__all__ = [
    "DatabaseManager",
    "slugify_label",
    "ensure_case_structure",
    "find_case_database",
    "CASE_MIGRATIONS_DIR",
    "EVIDENCE_MIGRATIONS_DIR",
    "CASE_DB_SUFFIX",
    "LEGACY_CASE_DB_SUFFIX",
    "CASE_DB_GLOB",
    "LEGACY_CASE_DB_GLOB",
    "EvidenceRemovedError",
    "clear_refused_evidences",
]

LOGGER = get_logger("core.database.manager")

# Case database filename suffixes
CASE_DB_SUFFIX = "_surfsifter.sqlite"
LEGACY_CASE_DB_SUFFIX = "_browser.sqlite"
CASE_DB_GLOB = "*_surfsifter.sqlite"
LEGACY_CASE_DB_GLOB = "*_browser.sqlite"


_SLUG_INVALID_RE = re.compile(r"[^a-z0-9-]+")
_SLUG_DUP_DASH_RE = re.compile(r"-+")


def slugify_label(label: Optional[str], evidence_id: int) -> str:
    """
    Convert an evidence label into a filesystem-friendly slug.

    Label is now always required (auto-derived from E01 filename).
    The fallback to ev-<id> is no longer used.

    Args:
        label: Evidence label (typically E01 base filename)
        evidence_id: Evidence ID (kept for backward compatibility, not used)

    Returns:
        Slugified label prefixed with 'ev-' if it doesn't start with a letter

    Example:
        >>> slugify_label("4Dell Latitude CPi", 1)
        'ev-4dell-latitude-cpi'
    """
    if not label:
        raise ValueError(f"Evidence label is required (evidence_id={evidence_id})")

    slug = label.strip().lower().replace("_", "-")
    slug = _SLUG_INVALID_RE.sub("-", slug)
    slug = _SLUG_DUP_DASH_RE.sub("-", slug).strip("-")

    if not slug:
        raise ValueError(f"Evidence label '{label}' resulted in empty slug (evidence_id={evidence_id})")

    # Prefix with 'ev-' if slug doesn't start with a letter
    if not slug[0].isalpha():
        slug = f"ev-{slug}"

    return slug


def ensure_case_structure(case_folder: Path) -> Path:
    """
    Ensure the standard folder structure exists inside a case directory.

    Returns the path to the ``evidences`` subfolder.
    """
    case_folder = case_folder.resolve()
    evidences_dir = case_folder / "evidences"
    evidences_dir.mkdir(parents=True, exist_ok=True)

    # Create logs directory for evidence-level audit logs
    logs_dir = case_folder / "logs"
    logs_dir.mkdir(exist_ok=True)

    return evidences_dir


def find_case_database(case_folder: Path) -> Optional[Path]:
    """
    Find the case database file in the case folder.

    Looks for files matching the *_surfsifter.sqlite naming convention first,
    then falls back to the legacy *_browser.sqlite pattern for backward
    compatibility with cases created before the SurfSifter rename.

    Args:
        case_folder: Path to case workspace

    Returns:
        Path to case database file, or None if not found

    Example:
        >>> db_path = find_case_database(Path("/cases/CASE-001"))
        >>> # Returns: /cases/CASE-001/CASE-001_surfsifter.sqlite
        >>> # Or (legacy): /cases/CASE-001/CASE-001_browser.sqlite
    """
    if not case_folder.exists():
        return None

    # Primary: look for *_surfsifter.sqlite
    dbs = list(case_folder.glob(CASE_DB_GLOB))
    if dbs:
        dbs.sort()
        return dbs[0]

    # Fallback: look for legacy *_browser.sqlite
    legacy_dbs = list(case_folder.glob(LEGACY_CASE_DB_GLOB))
    if legacy_dbs:
        legacy_dbs.sort()
        LOGGER.info("Found legacy case database: %s", legacy_dbs[0].name)
        return legacy_dbs[0]

    return None


CASE_MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"
EVIDENCE_MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations_evidence"


# One lock per database file, shared by every DatabaseManager of the process:
# loaders open their own CaseDataAccess (and so their own DatabaseManager), so
# a lock per instance would not keep two threads from creating and migrating
# a new evidence database at the same time (issue #106).
_OPEN_LOCKS: Dict[str, threading.Lock] = {}
_OPEN_LOCKS_GUARD = threading.Lock()


def _open_lock(path_key: str) -> threading.Lock:
    """Return the lock that serialises opening the database at ``path_key``."""
    with _OPEN_LOCKS_GUARD:
        lock = _OPEN_LOCKS.get(path_key)
        if lock is None:
            lock = threading.Lock()
            _OPEN_LOCKS[path_key] = lock
        return lock


# Every DatabaseManager of the process, and the evidence ids that are refused
# per case database (issue #175). Loaders and workers open managers of their
# own, so closing the connections of a removed evidence and refusing its id
# must reach all of them, not only the manager of the main window.
_MANAGERS: "weakref.WeakSet[DatabaseManager]" = weakref.WeakSet()
_REFUSED_EVIDENCES: Dict[str, Set[int]] = {}
_REGISTRY_LOCK = threading.Lock()

# Identity of a database file: (device, inode); None when there is no file
_FileId = Optional[Tuple[int, int]]


def _file_id(path: str) -> _FileId:
    """Device and inode of the file at ``path``, None if it is not there."""
    try:
        stat = os.stat(path)
    except OSError:
        return None
    return (stat.st_dev, stat.st_ino)


def clear_refused_evidences(case_db_path: Path) -> None:
    """
    Admit every evidence id of a case database again (a case was opened).

    A refused id belongs to one session of a case: within one case database
    an evidence id is not given out again, but **Import Case** with
    **Overwrite** can put a database whose ids start over at the same path.
    """
    with _REGISTRY_LOCK:
        _REFUSED_EVIDENCES.pop(str(Path(case_db_path).resolve()), None)


class DatabaseManager:
    """
    Helper responsible for resolving and opening case/evidence databases.

    Added per-thread connection caching to prevent file descriptor leaks.
    Connections are cached per (thread_id, db_path) and reused within the same thread.
    Call close_all() when done to properly release resources.

    For now evidence connections fall back to the case database. The evidence-local
    split will be enabled in a later milestone once the migration is in place.

    Note:
        As of, case_db_path is required and must follow the naming convention:
        {case_number}_surfsifter.sqlite (e.g., CASE-2025-001_surfsifter.sqlite)
        Legacy _browser.sqlite naming is still supported for opening existing cases.
    """

    def __init__(
        self,
        case_folder: Path,
        *,
        enable_split: bool = True,
        case_db_path: Path,
    ) -> None:
        self.case_folder = case_folder.resolve()
        self.enable_split = enable_split
        self._case_db_path = case_db_path.resolve()
        # Thread-safe connection cache
        # Key: (thread_id, db_path_str), Value: sqlite3.Connection
        self._conn_cache: Dict[tuple, sqlite3.Connection] = {}
        # The file each cached connection was opened on (same key; issue #175)
        self._conn_file_ids: Dict[tuple, _FileId] = {}
        self._cache_lock = threading.Lock()
        ensure_case_structure(self.case_folder)
        with _REGISTRY_LOCK:
            _MANAGERS.add(self)

    def __enter__(self) -> "DatabaseManager":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:  # noqa: ANN001
        self.close_all()

    @property
    def case_db_path(self) -> Path:
        """Absolute path to the case database."""
        return self._case_db_path

    def get_case_conn(self) -> sqlite3.Connection:
        """Return a connection to the case database, creating it if necessary."""
        return self._get_or_create_conn(self._case_db_path, init_case=True)

    def get_evidence_label(self, evidence_id: int) -> Optional[str]:
        """The name of the evidence in the case database (None without such an evidence)."""
        row = self.get_case_conn().execute(
            "SELECT label FROM evidences WHERE id = ?", (evidence_id,)
        ).fetchone()
        return row[0] if row else None

    def get_evidence_conn(
        self,
        evidence_id: int,
        label: Optional[str] = None,
    ) -> sqlite3.Connection:
        """
        Return a connection for the given evidence.

        Evidence-local databases are not enabled yet; the case connection is returned
        as a temporary measure to preserve existing behaviour.

        Raises:
            EvidenceRemovedError: The evidence was removed from the case (or
                is being removed, see ``refuse_evidence``); no folder and no
                file is made for it
        """
        if not self.enable_split:
            return self.get_case_conn()

        self._check_not_refused(evidence_id)
        db_path = self.evidence_db_path(evidence_id, label)
        return self._get_or_create_conn(db_path, init_case=False, evidence_id=evidence_id)

    def evidence_db_path(
        self,
        evidence_id: int,
        label: Optional[str] = None,
        *,
        create_dirs: bool = True,
    ) -> Path:
        """
        Resolve the on-disk path for the evidence database.

        Directories are created by default so callers can immediately persist files.

        Raises:
            EvidenceRemovedError: ``create_dirs`` is True and the evidence was
                removed from the case (``refuse_evidence``); its folder is
                not made again
        """
        if create_dirs:
            self._check_not_refused(evidence_id)
        slug = slugify_label(label, evidence_id)
        evidences_dir = ensure_case_structure(self.case_folder)
        evidence_dir = evidences_dir / slug
        if create_dirs:
            evidence_dir.mkdir(parents=True, exist_ok=True)
        return evidence_dir / f"evidence_{slug}.sqlite"

    def evidence_db_exists(self, evidence_id: int, label: str) -> bool:
        """
        Check if evidence database file exists (without creating it).

        IMPORTANT: This must be called BEFORE get_evidence_conn() to prevent
        auto-creation. The _get_or_create_conn() method always creates the
        database on first access.

        Args:
            evidence_id: Evidence ID
            label: Evidence label (required to compute the database path)

        Returns:
            True if the evidence database file exists, False otherwise
        """
        db_path = self.evidence_db_path(evidence_id, label, create_dirs=False)
        return db_path.exists()

    def close_all(self) -> None:
        """
        Close all cached SQLite connections.

        Properly closes all connections in the cache to prevent
        file descriptor leaks. Should be called when the DatabaseManager
        is no longer needed.

        Note: SQLite connections have thread affinity. If close_all() is called
        from a different thread than where the connection was created, a warning
        may be logged. This is expected behavior and the connection will still
        be removed from the cache.
        """
        with self._cache_lock:
            keys_to_remove = []
            for key, conn in list(self._conn_cache.items()):
                try:
                    conn.close()
                    keys_to_remove.append(key)
                    LOGGER.debug("Closed cached connection: %s", key[1])
                except sqlite3.ProgrammingError as e:
                    # SQLite thread affinity - connection was created in different thread
                    # This is expected when closing from a different thread
                    LOGGER.warning(
                        "Connection %s could not be closed due to thread affinity: %s",
                        key[1],
                        e,
                    )
                except Exception as e:
                    LOGGER.warning("Error closing connection %s: %s", key[1], e)
            for key in keys_to_remove:
                self._conn_cache.pop(key, None)
                self._conn_file_ids.pop(key, None)

    def close_thread_connections(self) -> None:
        """
        Close cached connections for the current thread only.

        Should be called by worker threads when they're done to properly
        release resources. This is thread-safe and avoids cross-thread close issues.
        """
        thread_id = threading.get_ident()
        with self._cache_lock:
            keys_to_remove = [k for k in self._conn_cache if k[0] == thread_id]
            for key in keys_to_remove:
                conn = self._conn_cache.pop(key)
                self._conn_file_ids.pop(key, None)
                try:
                    conn.close()
                    LOGGER.debug("Closed thread connection: %s", key[1])
                except Exception as e:
                    LOGGER.warning("Error closing thread connection %s: %s", key[1], e)

    # Removed evidences (issue #175) ------------------------------------

    def refuse_evidence(self, evidence_id: int) -> None:
        """
        Refuse the evidence from now on, in every manager of this case.

        ``get_evidence_conn`` and ``evidence_db_path`` (with ``create_dirs``)
        raise ``EvidenceRemovedError`` for it, so a late request (a worker
        that is still ending) does not make its folder and database again.
        Lasts until ``admit_evidence`` or ``clear_refused_evidences``.
        """
        with _REGISTRY_LOCK:
            _REFUSED_EVIDENCES.setdefault(str(self._case_db_path), set()).add(int(evidence_id))

    def admit_evidence(self, evidence_id: int) -> None:
        """Take back ``refuse_evidence`` (the removal did not happen)."""
        with _REGISTRY_LOCK:
            refused = _REFUSED_EVIDENCES.get(str(self._case_db_path))
            if refused is not None:
                refused.discard(int(evidence_id))

    def is_evidence_refused(self, evidence_id: int) -> bool:
        """True if the evidence is refused (``refuse_evidence``)."""
        with _REGISTRY_LOCK:
            return int(evidence_id) in _REFUSED_EVIDENCES.get(str(self._case_db_path), ())

    def close_evidence_connections(self, evidence_id: int, label: Optional[str]) -> int:
        """
        Close and forget every cached connection to the database of one
        evidence: of all threads, in every ``DatabaseManager`` of this case
        in the process.

        The caller makes sure that no thread is working on the evidence (no
        run, no load): closing a connection while another thread runs a
        statement on it ends the process. A thread that still holds such a
        connection gets ``sqlite3.ProgrammingError`` when it uses it.

        Returns:
            The number of connections closed (0 for a name that gives no
            folder name: such an evidence has no database)
        """
        try:
            db_path = self.evidence_db_path(evidence_id, label, create_dirs=False)
        except ValueError:
            return 0
        path_key = str(db_path.resolve())
        with _REGISTRY_LOCK:
            managers = [
                manager for manager in list(_MANAGERS)
                if manager._case_db_path == self._case_db_path
            ]
        closed = 0
        for manager in managers:
            closed += manager._close_path_connections(path_key)
        if closed:
            LOGGER.info("Closed %d cached connection(s) of evidence id=%s", closed, evidence_id)
        return closed

    def _close_path_connections(self, path_key: str) -> int:
        """Close and forget the cached connections to ``path_key``, of all threads."""
        with self._cache_lock:
            keys = [key for key in self._conn_cache if key[1] == path_key]
            conns = [self._conn_cache.pop(key) for key in keys]
            for key in keys:
                self._conn_file_ids.pop(key, None)
        for key, conn in zip(keys, conns):
            try:
                conn.close()
            except Exception as exc:
                LOGGER.warning("Error closing connection %s: %s", key[1], exc)
        return len(conns)

    def _check_not_refused(self, evidence_id: int) -> None:
        if self.is_evidence_refused(evidence_id):
            raise EvidenceRemovedError(
                f"Evidence id={evidence_id} was removed from the case; its database is not opened again"
            )

    # Internal helpers -------------------------------------------------

    def _get_or_create_conn(
        self,
        path: Path,
        *,
        init_case: bool,
        evidence_id: Optional[int] = None,
    ) -> sqlite3.Connection:
        """
        Get or create a cached connection for the given database path.

        Connections are now cached per (thread_id, db_path) to prevent
        creating excessive file descriptors while maintaining thread safety.
        """
        real_path = path.resolve()
        thread_id = threading.get_ident()
        cache_key = (thread_id, str(real_path))

        with self._cache_lock:
            # Check if we have a cached connection for this thread+path
            if cache_key in self._conn_cache:
                conn = self._conn_cache[cache_key]
                # A connection whose file was deleted or replaced still
                # answers, and writes to the old file (issue #175)
                if _file_id(cache_key[1]) != self._conn_file_ids.get(cache_key):
                    LOGGER.warning(
                        "Database file was deleted or replaced, opening it again: %s", cache_key[1]
                    )
                    reusable = False
                else:
                    # Verify connection is still valid
                    try:
                        conn.execute("SELECT 1")
                        reusable = True
                    except sqlite3.Error:
                        LOGGER.debug("Removing stale connection from cache: %s", cache_key)
                        reusable = False
                if reusable:
                    return conn
                # This thread's own connection: closing it here is safe
                try:
                    conn.close()
                except Exception:
                    pass
                del self._conn_cache[cache_key]
                self._conn_file_ids.pop(cache_key, None)

        # Create the new connection outside the cache lock, but one thread at a
        # time per database file (issue #106): the existence check, baseline
        # check, migrations and column upgrades read the schema and then
        # change it, so two threads opening a new database at the same time
        # would apply the same migration twice or check a half-migrated
        # database. A thread that waited finds the finished database and
        # these steps find nothing left to do.
        with _open_lock(str(real_path)):
            if init_case:
                conn = init_db(self.case_folder, real_path)
            else:
                conn = _open_evidence_conn(real_path)

        file_id = _file_id(str(real_path))

        # Cache the connection
        with self._cache_lock:
            # Double-check another thread didn't create one while we were connecting
            if cache_key in self._conn_cache:
                # Another thread beat us, close our connection and use theirs
                try:
                    conn.close()
                except Exception:
                    pass
                return self._conn_cache[cache_key]
            self._conn_cache[cache_key] = conn
            self._conn_file_ids[cache_key] = file_id
            LOGGER.debug("Cached new connection: %s (total: %d)", cache_key, len(self._conn_cache))

        return conn


def _open_evidence_conn(real_path: Path) -> sqlite3.Connection:
    """
    Open an evidence database, creating and migrating it when needed.

    The caller holds the open lock of ``real_path``. A connection whose setup
    fails is closed before the error is raised.
    """
    if not real_path.parent.exists():
        real_path.parent.mkdir(parents=True, exist_ok=True)
    db_exists = real_path.exists()

    conn = sqlite3.connect(real_path, check_same_thread=False, factory=HoldingConnection)
    try:
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")  # Wait up to 10s for locks

        # Phase 1 performance optimizations for large datasets
        conn.execute("PRAGMA synchronous = NORMAL;")  # Faster writes, safe for forensic use
        conn.execute("PRAGMA cache_size = -64000;")  # 64MB cache (default is ~2MB)
        conn.execute("PRAGMA temp_store = MEMORY;")  # Use RAM for temp tables

        conn.row_factory = sqlite3.Row
        if db_exists:
            _assert_evidence_baseline(conn, real_path)
        migrate(conn, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
        # Ensure  columns exist (handles v1.8.x upgrade path), and the unique
        # key of a file_list row (issue #159)
        _ensure_file_list_partition_columns(conn)
        # Ensure  columns exist (handles  upgrade path)
        _ensure_cookies_origin_attributes_columns(conn)
        # Ensure  columns exist (handles  upgrade path)
        _ensure_extensions_preferences_columns(conn)
        # Ensure  columns exist (handles pre- upgrade path)
        _ensure_jump_list_working_directory_column(conn)
        # Ensure  columns exist (handles pre- upgrade path)
        _ensure_browser_history_forensic_columns(conn)
        # Ensure  columns exist (handles pre- upgrade path)
        _ensure_autofill_enhancement_columns(conn)
        # Ensure DPAPI decrypt columns exist (handles pre-DPAPI upgrade path)
        _ensure_dpapi_decrypt_columns(conn)
        # Per-phase run outcome in extractor statistics (issue #102)
        _ensure_extractor_statistics_phase_columns(conn)
        # Failed and skipped counts of the extraction in extractor statistics (issue #141)
        _ensure_extractor_statistics_extraction_counts_columns(conn)
        # Partition and entry type in the hsts_entries unique key (issue #94)
        _ensure_hsts_entries_key(conn)
        # Partition of the source file in os_indicators (issue #93)
        _ensure_os_indicators_partition_column(conn)
        # Partition of the source file in image_discoveries and its key (issue #122)
        _ensure_image_discoveries_partition_key(conn)
        # The extractor of a row in the tables several extractors share (issue #155)
        _ensure_discovered_by_on_shared_tables(conn)
        # How a step ended, in process_log (issue #155)
        _ensure_process_log_status_column(conn)
        # Whether the run of a download verified TLS certificates (issue #183)
        _ensure_download_tls_verified_columns(conn)
        # Foreground time and page end reason of a Chromium visit (issue #9)
        _ensure_browser_history_context_annotation_columns(conn)
        # The file the state of a Chromium extension came from (issue #160)
        _ensure_browser_extensions_state_source_column(conn)
        # Whether the page of a Sandbox Viewer screenshot had a verified TLS certificate (issue #184)
        _ensure_screenshots_tls_verified_column(conn)
        # The Firefox container of a tab and of stored site data (issue #4)
        _ensure_user_context_id_columns(conn)
        # URL search index objects (issue #62); never raises, so missing
        # FTS5 support cannot block opening the case.
        ensure_url_search_index(conn)
    except BaseException:
        try:
            conn.close()
        except Exception:
            pass
        raise
    return conn


def _ensure_file_list_partition_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure file_list has partition_index and inode columns (upgrade).

    This handles the upgrade path from v1.8.x databases where the 0001 baseline
    didn't include these columns. SQLite doesn't support "ALTER TABLE ... ADD
    COLUMN IF NOT EXISTS", so we check via PRAGMA and add if missing.

    Also ensures the unique key of a row (``_ensure_file_list_unique_index``):
    the same file path on different partitions (multi-partition EWF support),
    and a live and a deleted entry of one path (#159), are separate rows.
    Handles both named indexes and table-level UNIQUE constraints (auto-indexes).

    Called after migrate() to ensure columns exist before any code uses them.
    """
    # Check if file_list table exists (guard against partially-created DBs)
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "file_list" not in tables:
        LOGGER.debug("file_list table does not exist, skipping column upgrade")
        return

    # Check current columns in file_list
    columns = {row[1] for row in conn.execute("PRAGMA table_info(file_list)")}

    needs_commit = False

    if "partition_index" not in columns:
        conn.execute("ALTER TABLE file_list ADD COLUMN partition_index INTEGER DEFAULT -1")
        LOGGER.info("Added partition_index column to file_list (v1.8.x upgrade)")
        needs_commit = True

    if "inode" not in columns:
        conn.execute("ALTER TABLE file_list ADD COLUMN inode TEXT")
        LOGGER.info("Added inode column to file_list (v1.8.x upgrade)")
        needs_commit = True

    # Part of the unique key (#159); the baseline has it, older tables may not
    if "deleted" not in columns:
        conn.execute("ALTER TABLE file_list ADD COLUMN deleted BOOLEAN DEFAULT 0")
        LOGGER.info("Added deleted column to file_list")
        needs_commit = True

    # Ensure partition index exists (idempotent)
    conn.execute("""
        CREATE INDEX IF NOT EXISTS idx_file_list_partition
        ON file_list(evidence_id, partition_index)
    """)

    # Always check and fix unique constraints (not just when columns_added)
    # This handles: 1) fresh upgrades, 2) DBs with columns but old index, 3) re-runs
    _ensure_file_list_unique_index(conn)

    if needs_commit:
        conn.commit()


# Unique key of file_list since migration 0021 (#159), and the index it
# replaces. A live file and a deleted entry with the same path are two rows, and
# so are deleted entries of one path with different metadata addresses. Rows
# equal in all five parts name the same metadata record, from which fls takes
# times and size: the first one stays (INSERT OR IGNORE).
FILE_LIST_UNIQUE_KEY_INDEX = "idx_file_list_unique_entry"
FILE_LIST_FORMER_UNIQUE_INDEX = "idx_file_list_unique_path"
FILE_LIST_UNIQUE_KEY_SQL = (
    f"CREATE UNIQUE INDEX IF NOT EXISTS {FILE_LIST_UNIQUE_KEY_INDEX} ON file_list("
    "evidence_id, COALESCE(partition_index, -1), file_path, "
    "COALESCE(deleted, 0), COALESCE(inode, ''))"
)


def _ensure_file_list_unique_index(conn: sqlite3.Connection) -> None:
    """
    Ensure file_list has its unique key (marker migration 0021, #159).

    Handles three cases:
    1. Table-level UNIQUE constraint (auto-index of a test or very old
       database) → recreate the table without it, with the key
    2. Key index present, former index gone → no-op
    3. Otherwise → create the key index, drop the former path-only index

    The former key (evidence, partition, path) is stricter than the new one,
    so creating the new index cannot fail on rows the former index allowed.
    Without any unique index (a database the helper never saw) duplicates are
    possible: then the later rows of a key are removed first.
    """
    indexes = conn.execute("""
        SELECT name FROM sqlite_master
        WHERE type='index' AND tbl_name='file_list'
    """).fetchall()
    index_names = {row[0] for row in indexes}

    # Auto-indexes from table-level UNIQUE constraints have names like
    # 'sqlite_autoindex_file_list_1'; they would hold a path to one row
    if any(name.startswith("sqlite_autoindex_") for name in index_names):
        LOGGER.info("Detected table-level UNIQUE constraint, rebuilding file_list table")
        _rebuild_file_list_without_unique_constraint(conn)
        return

    if (
        FILE_LIST_UNIQUE_KEY_INDEX in index_names
        and FILE_LIST_FORMER_UNIQUE_INDEX not in index_names
    ):
        LOGGER.debug("%s already present", FILE_LIST_UNIQUE_KEY_INDEX)
        return

    try:
        conn.execute(FILE_LIST_UNIQUE_KEY_SQL)
    except sqlite3.IntegrityError:
        _dedupe_file_list(conn)
        conn.execute(FILE_LIST_UNIQUE_KEY_SQL)
    conn.execute(f"DROP INDEX IF EXISTS {FILE_LIST_FORMER_UNIQUE_INDEX}")
    conn.commit()
    LOGGER.info(
        "file_list unique key includes the deleted flag and the metadata address"
    )


def _dedupe_file_list(conn: sqlite3.Connection) -> None:
    """
    Remove duplicate file_list rows that violate the unique key; the first row
    of a key stays.
    """
    dupes = conn.execute("""
        SELECT COUNT(*) FROM (
            SELECT 1 FROM file_list
            GROUP BY evidence_id, COALESCE(partition_index, -1), file_path,
                     COALESCE(deleted, 0), COALESCE(inode, '')
            HAVING COUNT(*) > 1
        )
    """).fetchone()[0]
    if not dupes:
        return
    LOGGER.warning("Deduplicating %d file_list key(s) before creating the unique index", dupes)
    conn.execute("""
        DELETE FROM file_list
        WHERE id NOT IN (
            SELECT MIN(id) FROM file_list
            GROUP BY evidence_id, COALESCE(partition_index, -1), file_path,
                     COALESCE(deleted, 0), COALESCE(inode, '')
        )
    """)
    conn.commit()


def _rebuild_file_list_without_unique_constraint(conn: sqlite3.Connection) -> None:
    """
    Rebuild file_list table without table-level UNIQUE constraint.

    SQLite doesn't allow dropping constraints, so we must:
    1. Create a new table without the UNIQUE constraint
    2. Copy all data
    3. Drop old table
    4. Rename new table
    5. Create the correct unique index
    """
    # Get current column definitions (excluding constraints)
    columns_info = conn.execute("PRAGMA table_info(file_list)").fetchall()

    # Build column definitions for new table
    col_defs = []
    for col in columns_info:
        cid, name, type_, notnull, default_value, pk = col
        parts = [name, type_ if type_ else ""]
        if pk:
            parts.append("PRIMARY KEY")
        if notnull and not pk:
            parts.append("NOT NULL")
        if default_value is not None:
            parts.append(f"DEFAULT {default_value}")
        col_defs.append(" ".join(filter(None, parts)))

    col_names = [col[1] for col in columns_info]
    col_list = ", ".join(col_names)
    col_set = set(col_names)

    # Create new table without UNIQUE constraint
    create_sql = f"CREATE TABLE file_list_new ({', '.join(col_defs)})"
    conn.execute(create_sql)

    # Copy data
    conn.execute(f"INSERT INTO file_list_new ({col_list}) SELECT {col_list} FROM file_list")

    # Swap tables
    conn.execute("DROP TABLE file_list")
    conn.execute("ALTER TABLE file_list_new RENAME TO file_list")

    # Create correct indexes (only for columns that exist). The table-level
    # constraint was stricter than the key, so the key cannot fail.
    conn.execute(FILE_LIST_UNIQUE_KEY_SQL)

    if "partition_index" in col_set:
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_file_list_partition
            ON file_list(evidence_id, partition_index)
        """)

    if "extension" in col_set:
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_file_list_extension
            ON file_list(extension)
        """)
        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_file_list_evidence_extension
            ON file_list(evidence_id, extension)
        """)

    conn.commit()
    LOGGER.info("Rebuilt file_list table with its unique key")


def _ensure_extensions_preferences_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure browser_extensions has Preferences-sourced columns (upgrade).

    This handles the upgrade path from  databases where the 0001 baseline
    didn't include these columns. SQLite doesn't support "ALTER TABLE ... ADD
    COLUMN IF NOT EXISTS", so we check via PRAGMA and add if missing.

    Called after migrate() to ensure columns exist before any code uses them.
    """
    # Check if browser_extensions table exists
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "browser_extensions" not in tables:
        LOGGER.debug("browser_extensions table does not exist, skipping column upgrade")
        return

    # Check current columns in browser_extensions
    columns = {row[1] for row in conn.execute("PRAGMA table_info(browser_extensions)")}

    needs_commit = False
    new_columns = [
        ("disable_reasons", "TEXT"),
        ("install_location", "INTEGER"),
        ("install_location_text", "TEXT"),
        ("from_webstore", "INTEGER"),
        ("granted_permissions", "TEXT"),
    ]

    for col_name, col_type in new_columns:
        if col_name not in columns:
            conn.execute(f"ALTER TABLE browser_extensions ADD COLUMN {col_name} {col_type}")
            LOGGER.info("Added %s column to browser_extensions (upgrade)", col_name)
            needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_browser_history_forensic_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure browser_history has forensic columns (upgrade).

    Adds columns for Chromium visit metadata:
    - transition_type: Navigation type (link, typed, bookmark, etc.)
    - from_visit: Referrer visit ID for navigation chain reconstruction
    - visit_duration_ms: Time spent on page in milliseconds
    - hidden: Whether visit is hidden (subframes, errors)
    - chromium_visit_id: Original visit.id from Chromium database
    - chromium_url_id: Original urls.id from Chromium database

    Called after migrate() to ensure columns exist before any code uses them.
    """
    # Check if browser_history table exists
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "browser_history" not in tables:
        LOGGER.debug("browser_history table does not exist, skipping forensic column upgrade")
        return

    # Check current columns in browser_history
    columns = {row[1] for row in conn.execute("PRAGMA table_info(browser_history)")}

    needs_commit = False
    new_columns = [
        ("transition_type", "INTEGER"),
        ("from_visit", "INTEGER"),
        ("visit_duration_ms", "INTEGER"),
        ("hidden", "INTEGER DEFAULT 0"),
        ("chromium_visit_id", "INTEGER"),
        ("chromium_url_id", "INTEGER"),
    ]

    for col_name, col_type in new_columns:
        if col_name not in columns:
            conn.execute(f"ALTER TABLE browser_history ADD COLUMN {col_name} {col_type}")
            LOGGER.info("Added %s column to browser_history (upgrade)", col_name)
            needs_commit = True

    # Add indexes if they don't exist
    indexes = {row[1] for row in conn.execute("PRAGMA index_list(browser_history)")}
    if "idx_browser_history_transition" not in indexes:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_browser_history_transition ON browser_history(transition_type)")
        LOGGER.info("Added idx_browser_history_transition index")
        needs_commit = True
    if "idx_browser_history_from_visit" not in indexes:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_browser_history_from_visit ON browser_history(from_visit)")
        LOGGER.info("Added idx_browser_history_from_visit index")
        needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_autofill_enhancement_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure autofill and credentials have  enhancement columns.

    Adds columns for:
    - autofill: field_id_hash (Edge autofill_edge_field_values), is_deleted (deletion tracking)
    - credentials: is_insecure, is_breached, password_notes (security metadata)

    Called after migrate() to ensure columns exist before any code uses them.
    """
    # Get existing tables
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}

    needs_commit = False

    # Check and add autofill columns
    if "autofill" in tables:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(autofill)")}
        autofill_columns = [
            ("field_id_hash", "TEXT"),  # Edge-specific field hash
            ("is_deleted", "INTEGER DEFAULT 0"),  # Deletion flag
        ]
        for col_name, col_type in autofill_columns:
            if col_name not in columns:
                conn.execute(f"ALTER TABLE autofill ADD COLUMN {col_name} {col_type}")
                LOGGER.info("Added %s column to autofill (upgrade)", col_name)
                needs_commit = True

    # Check and add credentials columns
    if "credentials" in tables:
        columns = {row[1] for row in conn.execute("PRAGMA table_info(credentials)")}
        credentials_columns = [
            ("is_insecure", "INTEGER DEFAULT 0"),  # Insecure credentials flag
            ("is_breached", "INTEGER DEFAULT 0"),  # Breached credentials flag
            ("password_notes", "TEXT"),  # User password notes
        ]
        for col_name, col_type in credentials_columns:
            if col_name not in columns:
                conn.execute(f"ALTER TABLE credentials ADD COLUMN {col_name} {col_type}")
                LOGGER.info("Added %s column to credentials (upgrade)", col_name)
                needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_jump_list_working_directory_column(conn: sqlite3.Connection) -> None:
    """
    Ensure jump_list_entries has working_directory column (upgrade).

    The working_directory field is extracted from LNK files and shows where
    the application was launched from - forensically useful for understanding
    user activity context.

    Called after migrate() to ensure column exists before any code uses it.
    """
    # Check if jump_list_entries table exists
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "jump_list_entries" not in tables:
        LOGGER.debug("jump_list_entries table does not exist, skipping column upgrade")
        return

    # Check current columns in jump_list_entries
    columns = {row[1] for row in conn.execute("PRAGMA table_info(jump_list_entries)")}

    if "working_directory" not in columns:
        conn.execute("ALTER TABLE jump_list_entries ADD COLUMN working_directory TEXT")
        LOGGER.info("Added working_directory column to jump_list_entries (upgrade)")
        conn.commit()


def _ensure_cookies_origin_attributes_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure cookies has Firefox originAttributes columns (upgrade).

    Firefox stores originAttributes in moz_cookies for:
    - Container tabs (userContextId)
    - Private browsing (privateBrowsingId)
    - First-Party Isolation (firstPartyDomain)
    - State Partitioning (partitionKey)

    Also adds samesite_raw for preserving original integer values.

    Called after migrate() to ensure columns exist before any code uses them.
    """
    # Check if cookies table exists
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "cookies" not in tables:
        LOGGER.debug("cookies table does not exist, skipping column upgrade")
        return

    # Check current columns in cookies
    columns = {row[1] for row in conn.execute("PRAGMA table_info(cookies)")}

    needs_commit = False
    new_columns = [
        ("origin_attributes", "TEXT"),
        ("user_context_id", "INTEGER"),
        ("private_browsing_id", "INTEGER"),
        ("first_party_domain", "TEXT"),
        ("partition_key", "TEXT"),
        ("samesite_raw", "INTEGER"),
    ]

    for col_name, col_type in new_columns:
        if col_name not in columns:
            conn.execute(f"ALTER TABLE cookies ADD COLUMN {col_name} {col_type}")
            LOGGER.info("Added %s column to cookies (upgrade)", col_name)
            needs_commit = True

    # Add indexes for container/privacy forensics if they don't exist
    indexes = {row[1] for row in conn.execute("PRAGMA index_list(cookies)")}
    if "idx_cookies_user_context" not in indexes and "user_context_id" in columns | {c[0] for c in new_columns}:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_cookies_user_context ON cookies(evidence_id, user_context_id)")
        LOGGER.info("Added idx_cookies_user_context index")
        needs_commit = True
    if "idx_cookies_private_browsing" not in indexes and "private_browsing_id" in columns | {c[0] for c in new_columns}:
        conn.execute("CREATE INDEX IF NOT EXISTS idx_cookies_private_browsing ON cookies(evidence_id, private_browsing_id)")
        LOGGER.info("Added idx_cookies_private_browsing index")
        needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_dpapi_decrypt_columns(conn: sqlite3.Connection) -> None:
    """Ensure decryption columns exist on credentials, cookies, credit_cards tables."""
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}

    _add_columns = [
        ("credentials", [
            ("password_value_decrypted", "TEXT DEFAULT NULL"),
            ("decrypt_status", "TEXT DEFAULT NULL"),
        ]),
        ("cookies", [
            ("decrypted_value", "TEXT DEFAULT NULL"),
            ("decrypt_status", "TEXT DEFAULT NULL"),
        ]),
        ("credit_cards", [
            ("card_number_decrypted", "TEXT DEFAULT NULL"),
            ("decrypt_status", "TEXT DEFAULT NULL"),
        ]),
    ]

    needs_commit = False
    for table_name, columns_to_add in _add_columns:
        if table_name not in tables:
            continue
        # Safe: table_name comes from hardcoded _add_columns list above
        existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table_name})")}
        for col_name, col_def in columns_to_add:
            if col_name not in existing:
                conn.execute(f"ALTER TABLE {table_name} ADD COLUMN {col_name} {col_def}")
                LOGGER.info("Added %s column to %s (DPAPI decrypt upgrade)", col_name, table_name)
                needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_extractor_statistics_phase_columns(conn: sqlite3.Connection) -> None:
    """Ensure extractor_statistics has the per-phase status columns (marker migration 0007)."""
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "extractor_statistics" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(extractor_statistics)")}
    needs_commit = False
    for col_name in ("extraction_status", "ingestion_status"):
        if col_name not in existing:
            conn.execute(
                f"ALTER TABLE extractor_statistics ADD COLUMN {col_name} TEXT DEFAULT NULL"
            )
            LOGGER.info("Added %s column to extractor_statistics", col_name)
            needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_extractor_statistics_extraction_counts_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure extractor_statistics has the extraction's failed and skipped counts
    (marker migration 0014, issue #141).

    NULL means unknown (rows written before the migration).
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "extractor_statistics" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(extractor_statistics)")}
    needs_commit = False
    for col_name in ("extraction_failed", "extraction_skipped"):
        if col_name not in existing:
            conn.execute(
                f"ALTER TABLE extractor_statistics ADD COLUMN {col_name} TEXT DEFAULT NULL"
            )
            LOGGER.info("Added %s column to extractor_statistics", col_name)
            needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_os_indicators_partition_column(conn: sqlite3.Connection) -> None:
    """
    Ensure os_indicators has the partition_index column (marker migration 0011, #93).

    Rows written before the migration keep NULL: the partition their hive or
    plist was read from was not recorded.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "os_indicators" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(os_indicators)")}
    if "partition_index" not in existing:
        conn.execute(
            "ALTER TABLE os_indicators ADD COLUMN partition_index INTEGER DEFAULT NULL"
        )
        LOGGER.info("Added partition_index column to os_indicators")
        conn.commit()


# Unique index of hsts_entries since migration 0008 (#94), and the one it replaces
HSTS_ENTRIES_UNIQUE_KEY_INDEX = "idx_hsts_entries_unique_key"
HSTS_ENTRIES_FORMER_UNIQUE_INDEX = "idx_hsts_entries_unique"


def _ensure_hsts_entries_key(conn: sqlite3.Connection) -> None:
    """Ensure hsts_entries has entry_type and the partition-aware unique key (marker migration 0008).

    Adds ``entry_type`` (NULL on existing rows), creates the unique index on
    (evidence_id, hashed_host, source_path, partition, entry type) and drops
    the former index without partition and entry type (issue #94). The old
    key is stricter than the new one, so creating the new index cannot fail
    on existing rows.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "hsts_entries" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(hsts_entries)")}
    indexes = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='hsts_entries'"
    )}
    if (
        "entry_type" in existing
        and HSTS_ENTRIES_UNIQUE_KEY_INDEX in indexes
        and HSTS_ENTRIES_FORMER_UNIQUE_INDEX not in indexes
    ):
        return

    with conn:
        if "entry_type" not in existing:
            conn.execute("ALTER TABLE hsts_entries ADD COLUMN entry_type TEXT DEFAULT NULL")
            LOGGER.info("Added entry_type column to hsts_entries")
        conn.execute(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {HSTS_ENTRIES_UNIQUE_KEY_INDEX} "
            "ON hsts_entries(evidence_id, hashed_host, source_path, "
            "COALESCE(partition_index, -1), COALESCE(entry_type, ''))"
        )
        conn.execute(f"DROP INDEX IF EXISTS {HSTS_ENTRIES_FORMER_UNIQUE_INDEX}")
    LOGGER.info("hsts_entries unique key includes partition and entry type")


def _ensure_process_log_status_column(conn: sqlite3.Connection) -> None:
    """
    Ensure process_log has the status column (marker migration 0017, #155).

    Rows written before the migration keep NULL: only their exit code says
    how the step ended.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "process_log" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(process_log)")}
    if "status" not in existing:
        conn.execute("ALTER TABLE process_log ADD COLUMN status TEXT DEFAULT NULL")
        LOGGER.info("Added status column to process_log")
        conn.commit()


def _ensure_download_tls_verified_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure download_audit and downloads have ``tls_verified`` (marker
    migration 0019, issue #183).

    1 = the run verified TLS certificates, 0 = it did not. Rows written
    before the migration keep NULL.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    needs_commit = False
    for table in ("download_audit", "downloads"):
        if table not in tables:
            continue
        existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if "tls_verified" not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN tls_verified INTEGER DEFAULT NULL")
            LOGGER.info("Added tls_verified column to %s", table)
            needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_screenshots_tls_verified_column(conn: sqlite3.Connection) -> None:
    """
    Ensure screenshots has ``tls_verified`` (marker migration 0023, issue
    #184).

    1 = an https page whose certificate was verified, 0 = an https page of a
    host whose certificate was accepted in the Sandbox Viewer although it is
    not trusted. NULL for a page without a certificate, an upload and every
    row written before the migration.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "screenshots" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(screenshots)")}
    if "tls_verified" not in existing:
        conn.execute("ALTER TABLE screenshots ADD COLUMN tls_verified INTEGER DEFAULT NULL")
        LOGGER.info("Added tls_verified column to screenshots")
        conn.commit()


def _ensure_browser_extensions_state_source_column(conn: sqlite3.Connection) -> None:
    """
    Ensure browser_extensions has ``state_source_path`` (marker migration
    0022, issue #160): the evidence path of the Secure Preferences or
    Preferences file the state of a Chromium extension came from. Rows
    written before the migration keep NULL.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "browser_extensions" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(browser_extensions)")}
    if "state_source_path" not in existing:
        conn.execute("ALTER TABLE browser_extensions ADD COLUMN state_source_path TEXT DEFAULT NULL")
        LOGGER.info("Added state_source_path column to browser_extensions")
        conn.commit()


def _ensure_user_context_id_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure the tables of tabs and of stored site data have
    ``user_context_id`` (marker migration 0025, issue #4): the number of the
    Firefox container. Rows written before the migration keep NULL.
    """
    for table in ("session_tabs", "closed_tabs", "local_storage", "indexeddb_databases"):
        existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        # No columns: the table is not there
        if existing and "user_context_id" not in existing:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN user_context_id INTEGER DEFAULT NULL")
            LOGGER.info("Added user_context_id column to %s", table)
            conn.commit()


def _ensure_browser_history_context_annotation_columns(conn: sqlite3.Connection) -> None:
    """
    Ensure browser_history has the columns of the Chromium context annotations
    (marker migration 0020, issue #9).

    ``foreground_duration_ms`` and ``page_end_reason`` hold the values of
    ``context_annotations`` of the Chromium History database,
    ``page_end_reason_name`` the name of the code. Rows written before the
    migration keep NULL.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "browser_history" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(browser_history)")}
    needs_commit = False
    for col_name, col_type in (
        ("foreground_duration_ms", "INTEGER"),
        ("page_end_reason", "INTEGER"),
        ("page_end_reason_name", "TEXT"),
    ):
        if col_name not in existing:
            conn.execute(f"ALTER TABLE browser_history ADD COLUMN {col_name} {col_type} DEFAULT NULL")
            LOGGER.info("Added %s column to browser_history", col_name)
            needs_commit = True

    if needs_commit:
        conn.commit()


def _ensure_discovered_by_on_shared_tables(conn: sqlite3.Connection) -> None:
    """Ensure the tables several extractors share have ``discovered_by`` (marker migration 0016).

    Adds the column to the tables of ``DISCOVERED_BY_ADDED_TABLES`` that
    lack it and attributes the rows written before, where it is certain:
    the run id of the row is recorded for exactly one extractor in
    ``extracted_files``, ``extraction_warnings`` or ``extractor_statistics``
    of the same evidence, and that extractor writes the table
    (``SHARED_TABLE_WRITERS``). A row that cannot be attributed keeps NULL
    and is never replaced by an ingestion (issue #155); their number is
    logged.

    The rows are attributed only in the call that adds the column, in the
    same transaction: rows written afterwards get the name from the
    ingestion frame.
    """
    from .helpers.ingestion_rows import DISCOVERED_BY_ADDED_TABLES, SHARED_TABLE_WRITERS

    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    to_add = []
    for table in DISCOVERED_BY_ADDED_TABLES:
        if table not in tables:
            continue
        # Safe: table comes from the hardcoded DISCOVERED_BY_ADDED_TABLES
        existing = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
        if "discovered_by" not in existing:
            to_add.append((table, "run_id" in existing and "evidence_id" in existing))
    if not to_add:
        return

    sources = [
        table for table in ("extracted_files", "extraction_warnings", "extractor_statistics")
        if table in tables
    ]
    # One transaction: a column that was added has its rows attributed, or
    # is not there. (ALTER TABLE alone does not open one.)
    if conn.in_transaction:
        conn.commit()
    conn.execute("BEGIN IMMEDIATE")
    try:
        if sources:
            union = " UNION ".join(
                f"SELECT evidence_id, run_id, extractor_name FROM {source}" for source in sources
            )
            conn.execute("DROP TABLE IF EXISTS temp.run_extractor")
            conn.execute(
                "CREATE TEMP TABLE run_extractor AS "
                "SELECT evidence_id, run_id, MIN(extractor_name) AS extractor_name "
                f"FROM ({union}) "
                "WHERE run_id IS NOT NULL AND run_id != '' "
                "AND extractor_name IS NOT NULL AND extractor_name != '' "
                "GROUP BY evidence_id, run_id HAVING COUNT(DISTINCT extractor_name) = 1"
            )
            conn.execute(
                "CREATE INDEX temp.idx_run_extractor ON run_extractor(evidence_id, run_id)"
            )
        not_attributed = {}
        for table, has_run in to_add:
            conn.execute(f"ALTER TABLE {table} ADD COLUMN discovered_by TEXT DEFAULT NULL")
            if sources and has_run:
                # Only an extractor that writes the table: a run id can be
                # shared, and another extractor may have recorded nothing
                writers = SHARED_TABLE_WRITERS.get(table)
                limit = ""
                if writers is not None:
                    limit = f" AND r.extractor_name IN ({', '.join('?' for _ in writers)})"
                conn.execute(
                    f"UPDATE {table} SET discovered_by = ("
                    "SELECT r.extractor_name FROM temp.run_extractor r "
                    f"WHERE r.evidence_id = {table}.evidence_id AND r.run_id = {table}.run_id{limit}) "
                    "WHERE run_id IS NOT NULL",
                    list(writers or ()),
                )
            left = conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE discovered_by IS NULL"
            ).fetchone()[0]
            if left:
                not_attributed[table] = left
        if sources:
            conn.execute("DROP TABLE IF EXISTS temp.run_extractor")
        conn.commit()
    except BaseException:
        conn.rollback()
        raise

    for table, _has_run in to_add:
        if table in not_attributed:
            LOGGER.warning(
                "Added discovered_by to %s: %d row(s) written before could not be "
                "attributed to an extractor; no ingestion will replace them",
                table, not_attributed[table],
            )
        else:
            LOGGER.info("Added discovered_by column to %s", table)


# Unique index of image_discoveries since migration 0012 (#122), and the one it replaces
IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX = "idx_image_disc_unique_partition"
IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX = "idx_image_disc_unique"


def _ensure_image_discoveries_partition_key(conn: sqlite3.Connection) -> None:
    """Ensure image_discoveries has partition_index and the partition-aware key (marker migration 0012).

    Adds ``partition_index`` (NULL on existing rows: the partition was not
    recorded), creates the unique index with the former key plus the
    partition, and drops the former index (issue #122). The old key is
    stricter than the new one, so creating the new index cannot fail on
    existing rows.
    """
    tables = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )}
    if "image_discoveries" not in tables:
        return

    existing = {row[1] for row in conn.execute("PRAGMA table_info(image_discoveries)")}
    indexes = {row[0] for row in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='image_discoveries'"
    )}
    if (
        "partition_index" in existing
        and IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX in indexes
        and IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX not in indexes
    ):
        return

    with conn:
        if "partition_index" not in existing:
            conn.execute(
                "ALTER TABLE image_discoveries ADD COLUMN partition_index INTEGER DEFAULT NULL"
            )
            LOGGER.info("Added partition_index column to image_discoveries")
        conn.execute(
            f"CREATE UNIQUE INDEX IF NOT EXISTS {IMAGE_DISCOVERIES_UNIQUE_KEY_INDEX} "
            "ON image_discoveries("
            "evidence_id, image_id, discovered_by, run_id, "
            "COALESCE(fs_path, ''), "
            "COALESCE(partition_index, -1), "
            "COALESCE(carved_offset_bytes, -1), "
            "COALESCE(carved_tool_output, ''), "
            "COALESCE(cache_key, ''), "
            "COALESCE(cache_filename, ''))"
        )
        conn.execute(f"DROP INDEX IF EXISTS {IMAGE_DISCOVERIES_FORMER_UNIQUE_INDEX}")
    LOGGER.info("image_discoveries unique key includes the partition")


def _assert_evidence_baseline(conn: sqlite3.Connection, db_path: Path) -> None:
    """Reject legacy evidence databases that predate the consolidated baseline."""
    tables = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table';"
    ).fetchall()
    if not tables:
        return

    table_names = {row[0] for row in tables}
    if "schema_version" not in table_names:
        raise RuntimeError(
            f"Evidence database {db_path} lacks schema_version; start a fresh case."
        )

    versions = conn.execute(
        "SELECT version FROM schema_version ORDER BY version;"
    ).fetchall()
    if not versions:
        raise RuntimeError(
            f"Evidence database {db_path} has no schema_version entries; start a fresh case."
        )

    # Valid version sequence is always contiguous from 1..N
    version_list = [int(row[0]) for row in versions]
    expected_sequence = list(range(1, len(version_list) + 1))
    if version_list != expected_sequence:
        raise RuntimeError(
            f"Evidence database {db_path} uses legacy migrations ({version_list}); "
            "start a fresh case."
        )

    # Ensure baseline-only tables are present (guards against old version-1 schemas).
    # Requires image_discoveries table for multi-source provenance
    required_tables = {"favicons", "browser_extensions", "image_discoveries"}
    if not required_tables.issubset(table_names):
        missing = sorted(required_tables - table_names)
        raise RuntimeError(
            f"Evidence database {db_path} is missing baseline tables {missing}; start a fresh case."
        )
