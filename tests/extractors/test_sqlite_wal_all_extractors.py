"""Rows that are only in the write-ahead log of a copied database are read (#151).

A browser that keeps an SQLite database in WAL mode writes new rows to
``<database>-wal`` first and moves them into the database later. SQLite
reads the log only if it lies beside the database under exactly that name.

Every extractor that reads an SQLite database of the evidence is run on
directory evidence that holds the database in WAL mode: its schema is in the
database file, every row only in the ``-wal`` file. The test checks:

* the rows are in the evidence database after the ingestion (the database
  file alone has none);
* the copy of the ``-wal`` lies beside the copy of the database under its
  name plus ``-wal``, and no copy of a log lies anywhere else;
* ``manifest.json`` names the ``-wal`` with its size and hash;
* a second ingestion reads the same rows, and the copies of the database and
  of the ``-wal`` are unchanged (an open that writes would move the log into
  the database and delete it);
* without its ``-wal`` copy the ingestion stops with an error that names it;
* a ``-wal`` that the file list has and that cannot be read ends the
  extraction ``partial``, with a note that names it;
* a database copied in the middle of a write transaction, with its hot
  ``-journal``, is read in the last committed state from a temporary copy
  that SQLite rolled back: the rows are ingested, the copies of the database
  and of the ``-journal`` are unchanged, no temporary folder is left, and a
  warning says so.

A case with ``folder_copy`` (an extractor that copies a whole folder of the
evidence) is checked for the rows and the copies only: its manifest names the
folder, not the files in it.

The list of extractors is kept complete: an extractor whose package opens an
SQLite file (by its source), or whose ingestion of its re-ingestion fixture
opens an SQLite file of its output folder, must have a case here or a reason
in ``NOT_EVIDENCE_DATABASES``.
"""
from __future__ import annotations

import hashlib
import inspect
import json
import re
import shutil
import sqlite3
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Dict, List, Optional
from urllib.parse import unquote, urlsplit

import pytest

from core.database import DatabaseManager
from core.evidence_fs import MountedFS
from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import registry
from tests.extractors.reingest_fixtures.safari import RUN_FOLDER as SAFARI_RUN_FOLDER
from tests.extractors.test_reingest_all_extractors import (  # noqa: F401  (template_case is a fixture)
    EVIDENCE_ID as REINGEST_EVIDENCE_ID,
    template_case,
)
from tests.fixtures.file_list_discovery import add_to_file_list, write_file

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
FIREFOX = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abc123.default-release"
SAFARI = "Users/alice/Library/Safari"

# The first four bytes of a write-ahead log (both byte orders of its checksums)
WAL_MAGIC = (bytes.fromhex("377f0682"), bytes.fromhex("377f0683"))

# Extractors whose source opens an SQLite file that is not a database of the
# evidence, and why
NOT_EVIDENCE_DATABASES = {
    "browser_carver": "reads carved SQLite files; a carved file has no companion files",
    "cache_simple": (
        "its Application Cache ingestion opens an `Index` database of the output, but the "
        "extraction copies cache folders only and never the `Application Cache/Index` file"
    ),
    "cache_firefox": "opens the case database only",
    "filesystem_images": "opens the case database only",
    "file_list": "its settings widget opens the evidence database of the case",
}

_OPENS_SQLITE = re.compile(r"\bsqlite3\.connect\(|\bsafe_sqlite_connect\(|\bopen_copy_readonly\(")


# ---------------------------------------------------------------- databases
def from_fixture(extractor: str, relative: str) -> Callable[[Path, Path], None]:
    """A database that the re-ingestion fixture of ``extractor`` writes."""

    def build(target: Path, scratch: Path) -> None:
        out = scratch / f"fixture_{extractor}"
        out.mkdir()
        FIXTURES[extractor].build(out, None)
        shutil.copyfile(out / relative, target)

    return build


def chromium_localstorage(target: Path, scratch: Path) -> None:
    from tests.extractors.browser.chromium.test_storage_parsers import _create_localstorage_sqlite

    _create_localstorage_sqlite(target, {"theme": "dark", "user": "alice@mailhost.org"})


def quarantine(target: Path, scratch: Path) -> None:
    from tests.extractors.system.test_macos_plist_partitions import quarantine_db

    target.write_bytes(quarantine_db(scratch, 1))


def safari_favicon_icon(root: Path, scratch: Path) -> None:
    from tests.extractors.test_favicon_counts import _png_bytes

    for uuid in ("uuid1", "uuid2"):
        write_file(root, f"{SAFARI}/Favicon Cache/{uuid}", _png_bytes())


@dataclass
class WalCase:
    """One extractor with a database of the evidence it reads.

    Attributes:
        name: Registered name of the extractor
        database: Evidence path of the database
        build: Writes a complete database (target, scratch folder)
        table: Evidence table that gets rows from the database
        browsers: The ``browsers`` of the run config
        more_files: Writes other evidence files the run needs (root, scratch)
        folder_copy: Why the manifest names the folder of the database and
            not its files (then the manifest and failed-copy checks of the
            single files do not apply)
    """

    name: str
    database: str
    build: Callable[[Path, Path], None]
    table: str
    browsers: Optional[List[str]] = None
    more_files: Optional[Callable[[Path, Path], None]] = None
    folder_copy: str = ""
    extra_config: Dict[str, object] = field(default_factory=dict)


CASES = [
    # Chromium
    WalCase("chromium_autofill", f"{CHROME}/Web Data", from_fixture("chromium_autofill", "Web Data"),
            "autofill", ["chrome"]),
    WalCase("chromium_cookies", f"{CHROME}/Network/Cookies", from_fixture("chromium_cookies", "Cookies"),
            "cookies", ["chrome"]),
    WalCase("chromium_downloads", f"{CHROME}/History", from_fixture("chromium_downloads", "History_dl"),
            "browser_downloads", ["chrome"]),
    WalCase("chromium_favicons", f"{CHROME}/Favicons", from_fixture("chromium_favicons", "Favicons"),
            "favicons", ["chrome"]),
    WalCase("chromium_history", f"{CHROME}/History", from_fixture("chromium_history", "History"),
            "browser_history", ["chrome"]),
    WalCase("media_history", f"{CHROME}/Media History", from_fixture("media_history", "Media History"),
            "media_playback", ["chrome"]),
    WalCase("chromium_browser_storage", f"{CHROME}/Local Storage/https_example.com_0.localstorage",
            chromium_localstorage, "local_storage", ["chrome"],
            folder_copy="copies the Local Storage folder as a whole, with the names of its files; "
                        "a file of the folder that cannot be copied makes the run partial with a "
                        "note that names the folder"),
    # Firefox
    WalCase("firefox_autofill", f"{FIREFOX}/formhistory.sqlite",
            from_fixture("firefox_autofill", "formhistory.sqlite"), "autofill", ["firefox"]),
    WalCase("firefox_bookmarks", f"{FIREFOX}/places.sqlite",
            from_fixture("firefox_bookmarks", "places.sqlite"), "bookmarks", ["firefox"]),
    WalCase("firefox_browser_storage", f"{FIREFOX}/webappsstore.sqlite",
            from_fixture("firefox_browser_storage", "webappsstore.sqlite"), "local_storage", ["firefox"]),
    WalCase("firefox_cookies", f"{FIREFOX}/cookies.sqlite",
            from_fixture("firefox_cookies", "cookies.sqlite"), "cookies", ["firefox"]),
    WalCase("firefox_downloads", f"{FIREFOX}/places.sqlite",
            from_fixture("firefox_downloads", "places.sqlite"), "browser_downloads", ["firefox"]),
    WalCase("firefox_favicons", f"{FIREFOX}/favicons.sqlite",
            from_fixture("firefox_favicons", "favicons.sqlite"), "favicons", ["firefox"]),
    WalCase("firefox_history", f"{FIREFOX}/places.sqlite",
            from_fixture("firefox_history", "places.sqlite"), "browser_history", ["firefox"]),
    WalCase("firefox_permissions", f"{FIREFOX}/permissions.sqlite",
            from_fixture("firefox_permissions", "permissions.sqlite"), "site_permissions", ["firefox"]),
    # Safari
    WalCase("safari_history", f"{SAFARI}/History.db", from_fixture("safari_history", "History.db"),
            "browser_history"),
    WalCase("safari_cache", "Users/alice/Library/Caches/com.apple.Safari/Cache.db",
            from_fixture("safari_cache", f"{SAFARI_RUN_FOLDER}/Cache.db"), "urls"),
    WalCase("safari_favicons", f"{SAFARI}/Favicon Cache/Favicons.db",
            from_fixture("safari_favicons", f"{SAFARI_RUN_FOLDER}/favicons/alice/Favicons.db"),
            "favicons", more_files=safari_favicon_icon),
    WalCase("safari_storage", f"{SAFARI}/LocalStorage/https_a.example_0.localstorage",
            from_fixture("safari_storage", "https_a.example_0.localstorage"), "local_storage"),
    # System
    WalCase("system_macos_plist",
            "Users/alice/Library/Preferences/com.apple.LaunchServices.QuarantineEventsV2",
            quarantine, "os_indicators"),
]
CASE_IDS = [case.name for case in CASES]
FILE_CASES = [case for case in CASES if not case.folder_copy]


def wal_only_database(source: Path, target: Path) -> None:
    """Write ``target`` with ``-wal`` and ``-shm``: the schema of ``source`` in
    the database file, every row of it only in the ``-wal`` file.

    The connection that wrote the log is still open when the three files are
    copied, as on a running system, and automatic checkpoints are off: the
    log holds every row, deterministically.
    """
    src = sqlite3.connect(f"file:{source}?mode=ro", uri=True)
    objects = src.execute(
        "SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY rowid"
    ).fetchall()
    src.close()
    tables = [(name, sql) for kind, name, sql in objects if kind == "table" and not name.startswith("sqlite_")]

    work = target.parent / f"{target.name}.writer"
    work.mkdir()
    db = work / target.name
    conn = sqlite3.connect(db, isolation_level=None)
    try:
        assert conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        conn.execute("PRAGMA wal_autocheckpoint=0")
        for _name, sql in tables:
            conn.execute(sql)
        # The schema goes into the database file; the rows follow in the log
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        conn.execute("ATTACH DATABASE ? AS src", (f"file:{source}?mode=ro",))
        conn.execute("BEGIN")
        for name, _sql in tables:
            conn.execute(f'INSERT INTO main."{name}" SELECT * FROM src."{name}"')
        for kind, _name, sql in objects:
            if kind != "table":
                conn.execute(sql)
        conn.execute("COMMIT")
        conn.execute("DETACH DATABASE src")
        for suffix in ("", "-wal", "-shm"):
            shutil.copyfile(f"{db}{suffix}", f"{target}{suffix}")
    finally:
        conn.close()
    shutil.rmtree(work)


def hot_journal_database(source: Path, target: Path) -> None:
    """Write ``target`` with a hot ``-journal``: copied in the middle of a
    write transaction on ``source`` (rollback journal mode).

    The unfinished transaction deletes every row and fills a new table; a
    page cache of one page makes SQLite write changed pages into the database
    file before the commit, so the database file alone is not the last
    committed state. Rolled back, the database holds the rows of ``source``.
    """
    work = target.parent / f"{target.name}.writer"
    work.mkdir()
    db = work / target.name
    shutil.copyfile(source, db)
    conn = sqlite3.connect(db, isolation_level=None)
    try:
        assert conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0] == "delete"
        conn.execute("PRAGMA cache_size=1")
        conn.execute("PRAGMA cache_spill=1")
        tables = [name for (name,) in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")]
        conn.execute("BEGIN IMMEDIATE")
        for name in tables:
            conn.execute(f'DELETE FROM "{name}"')
        conn.execute("CREATE TABLE unfinished_transaction (data BLOB)")
        for _ in range(50):
            conn.execute("INSERT INTO unfinished_transaction VALUES (randomblob(4000))")
        for suffix in ("", "-journal"):
            shutil.copyfile(f"{db}{suffix}", f"{target}{suffix}")
        conn.execute("ROLLBACK")
    finally:
        conn.close()
    shutil.rmtree(work)


def _refused_read_only(database: Path) -> Optional[str]:
    """The error name of a read-only open of ``database``, or None if it reads."""
    conn = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        conn.execute("SELECT count(*) FROM sqlite_master").fetchone()
        return None
    except sqlite3.Error as exc:
        return exc.sqlite_errorname
    finally:
        conn.close()


def _rows_without_log(database: Path, scratch: Path) -> int:
    """Rows of all tables when the database file is read alone."""
    alone = scratch / "alone" / database.name
    alone.parent.mkdir(exist_ok=True)
    shutil.copyfile(database, alone)
    conn = sqlite3.connect(f"file:{alone}?immutable=1", uri=True)
    try:
        names = [name for (name,) in conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")]
        return sum(conn.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0] for name in names)
    finally:
        conn.close()


# ---------------------------------------------------------------- running
class Callbacks:
    def __init__(self) -> None:
        self.logs: List[tuple] = []
        self.errors: List[str] = []

    def on_step(self, *args, **kwargs):
        pass

    def on_progress(self, *args, **kwargs):
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error="", details=""):
        self.errors.append(f"{error} {details}".strip())

    def is_cancelled(self):
        return False


@dataclass
class Evidence:
    root: Path
    scratch: Path
    output_dir: Path


@pytest.fixture
def evidence_conn(case_context):
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture
def evidence(tmp_path) -> Evidence:
    root = tmp_path / "evidence"
    root.mkdir()
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    return Evidence(root, scratch, tmp_path / "output")


def _extract(case: WalCase, evidence: Evidence, case_context, evidence_conn) -> Callbacks:
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_conn,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        **case.extra_config,
    }
    if case.browsers:
        config["browsers"] = case.browsers
    callbacks = Callbacks()
    extractor = type(registry().get(case.name))()
    extractor.run_extraction(MountedFS(evidence.root), evidence.output_dir, config, callbacks)
    return callbacks


def _ingest(case: WalCase, evidence: Evidence, case_context, evidence_conn) -> Callbacks:
    config = {"evidence_id": case_context.evidence_id, "evidence_label": case_context.evidence_label}
    callbacks = Callbacks()
    extractor = type(registry().get(case.name))()
    extractor.run_ingestion(evidence.output_dir, evidence_conn, case_context.evidence_id, config, callbacks)
    return callbacks


def _manifests(output_dir: Path) -> List[dict]:
    paths = sorted(output_dir.glob("manifest.json")) + sorted(output_dir.glob("*/manifest.json"))
    return [json.loads(path.read_text()) for path in paths]


def _dicts(node):
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _dicts(value)
    elif isinstance(node, list):
        for value in node:
            yield from _dicts(value)


def _entry_of(manifests: List[dict], evidence_path: str) -> Optional[dict]:
    """The manifest entry of a file of the evidence (by its evidence path)."""
    for manifest in manifests:
        for node in _dicts(manifest):
            if any(node.get(key) == evidence_path for key in ("logical_path", "source_path")):
                return node
    return None


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _files(folder: Path) -> List[Path]:
    return sorted(path for path in folder.rglob("*") if path.is_file())


def _row_count(conn, table: str, evidence_id: int) -> int:
    return conn.execute(f'SELECT COUNT(*) FROM "{table}" WHERE evidence_id = ?', (evidence_id,)).fetchone()[0]


# Extractors whose files have no row in the audit of extracted files, and why
NOT_IN_AUDIT = {
    "chromium_browser_storage": "copies the storage folders as a whole; the audit has the folders",
    "firefox_browser_storage": "its manifest lists the files under storage_locations, and the audit "
                               "reads the key files (an open point of #151, not changed there)",
    "safari_storage": "its manifest lists the files under storage_locations, and the audit reads the "
                      "key files (an open point of #151, not changed there)",
}

# Extractors that record a failed copy (database or journal file) in the
# notes only, without a file entry, so the audit has no row of it either
FAILED_COPY_NOT_IN_AUDIT = {
    "safari_cache": "copies the files of the cache folder with code of its own; a failed copy is a note",
    "safari_favicons": "copies the files of the cache folder with code of its own; a failed copy is a note",
}


def _audit_rows(conn, evidence_id: int) -> Dict[str, dict]:
    """The rows of the audit of extracted files, by evidence path without the leading /."""
    cursor = conn.execute(
        "SELECT source_path, sha256, status, error_message FROM extracted_files WHERE evidence_id = ?",
        (evidence_id,),
    )
    return {
        (row[0] or "").lstrip("/"): {"sha256": row[1], "status": row[2], "error_message": row[3]}
        for row in cursor.fetchall()
    }


def _write_evidence(
    case: WalCase, evidence: Evidence, case_context, evidence_conn, *, wal_only: bool, hot_journal: bool = False,
) -> Path:
    complete = evidence.scratch / "complete.sqlite"
    case.build(complete, evidence.scratch)
    database = evidence.root / case.database
    database.parent.mkdir(parents=True, exist_ok=True)
    if wal_only:
        wal_only_database(complete, database)
    elif hot_journal:
        hot_journal_database(complete, database)
    else:
        shutil.copyfile(complete, database)
    if case.more_files:
        case.more_files(evidence.root, evidence.scratch)
    for path in _files(evidence.root):
        add_to_file_list(evidence_conn, case_context.evidence_id, path.relative_to(evidence.root).as_posix(), None)
    return database


# ---------------------------------------------------------------- tests
@pytest.mark.parametrize("case", CASES, ids=CASE_IDS)
def test_rows_only_in_the_log_are_ingested(case, evidence, case_context, evidence_conn):
    database = _write_evidence(case, evidence, case_context, evidence_conn, wal_only=True)
    wal = Path(f"{database}-wal")
    # The fixture: no row in the database file, the log is there
    assert _rows_without_log(database, evidence.scratch) == 0
    assert wal.stat().st_size > 0

    extraction = _extract(case, evidence, case_context, evidence_conn)
    assert extraction.errors == []

    # The copy of the log lies beside the copy of its database, under its name
    copies = _files(evidence.output_dir)
    wal_copies = [path for path in copies if _sha256(path) == _sha256(wal)]
    assert len(wal_copies) == 1, f"copies of the -wal: {wal_copies}"
    wal_copy = wal_copies[0]
    assert wal_copy.name.endswith("-wal")
    database_copy = wal_copy.with_name(wal_copy.name[: -len("-wal")])
    assert database_copy.is_file() and _sha256(database_copy) == _sha256(database)
    # No copy of a log lies under another name
    for path in copies:
        with open(path, "rb") as handle:
            if handle.read(4) in WAL_MAGIC:
                assert path.name.endswith("-wal") and path.with_name(path.name[:-4]).is_file(), path

    # The manifest names the log with its size and hash
    if not case.folder_copy:
        entry = _entry_of(_manifests(evidence.output_dir), f"{case.database}-wal")
        assert entry is not None, "manifest.json does not name the -wal"
        assert entry.get("size_bytes", entry.get("file_size_bytes")) == wal.stat().st_size
        assert entry.get("sha256") == _sha256(wal)

    # The audit of the extracted files has the database and its log
    if case.name not in NOT_IN_AUDIT:
        audit = _audit_rows(evidence_conn, case_context.evidence_id)
        assert audit.get(case.database, {}).get("sha256") == _sha256(database), sorted(audit)
        assert audit.get(f"{case.database}-wal", {}).get("sha256") == _sha256(wal), sorted(audit)
        assert audit[f"{case.database}-wal"]["status"] == "ok"

    first = _ingest(case, evidence, case_context, evidence_conn)
    assert first.errors == []
    rows = _row_count(evidence_conn, case.table, case_context.evidence_id)
    assert rows > 0, f"no row of the log in {case.table}"

    # A second ingestion reads the same, and the open changed no copy
    second = _ingest(case, evidence, case_context, evidence_conn)
    assert second.errors == []
    assert _row_count(evidence_conn, case.table, case_context.evidence_id) == rows
    assert _sha256(database_copy) == _sha256(database)
    assert _sha256(wal_copy) == _sha256(wal)

    if case.folder_copy:
        return
    # Without its log the ingestion stops and names it; the rows stay
    wal_copy.unlink()
    third = _ingest(case, evidence, case_context, evidence_conn)
    assert any(wal_copy.name in error for error in third.errors), third.errors
    assert _row_count(evidence_conn, case.table, case_context.evidence_id) == rows


@pytest.mark.parametrize("case", FILE_CASES, ids=[case.name for case in FILE_CASES])
def test_listed_log_that_cannot_be_read_is_a_failed_copy(case, evidence, case_context, evidence_conn):
    _write_evidence(case, evidence, case_context, evidence_conn, wal_only=False)
    # The file list has the log, the evidence cannot give it
    add_to_file_list(evidence_conn, case_context.evidence_id, f"{case.database}-wal", None)

    _extract(case, evidence, case_context, evidence_conn)

    manifests = _manifests(evidence.output_dir)
    assert [manifest.get("status") for manifest in manifests] == ["partial"]
    notes = manifests[0].get("notes") or []
    assert any(f"{case.database}-wal" in note for note in notes), notes
    # The audit of the extracted files has the failed copy with its error
    if case.name not in NOT_IN_AUDIT and case.name not in FAILED_COPY_NOT_IN_AUDIT:
        failed = _audit_rows(evidence_conn, case_context.evidence_id).get(f"{case.database}-wal")
        assert failed is not None and failed["status"] == "error" and failed["error_message"], failed


@pytest.mark.parametrize("case", CASES, ids=CASE_IDS)
def test_unfinished_transaction_is_rolled_back_in_a_temporary_copy(
    case, evidence, case_context, evidence_conn, tmp_path, monkeypatch,
):
    """A database copied in the middle of a write transaction, with its hot
    ``-journal``: SQLite refuses a read-only open. The rows of the last
    committed state are read from a temporary copy in which the transaction
    was rolled back; the copies in the output folder stay as they were."""
    from extractors._shared import sqlite_helpers

    database = _write_evidence(case, evidence, case_context, evidence_conn, wal_only=False, hot_journal=True)
    assert _refused_read_only(database) == "SQLITE_READONLY_ROLLBACK"
    temp_root = tmp_path / "temp"
    temp_root.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp_root))
    warnings: List[str] = []
    monkeypatch.setattr(sqlite_helpers.LOGGER, "warning", lambda msg, *args, **kw: warnings.append(msg % args))

    callbacks = _extract(case, evidence, case_context, evidence_conn)
    assert callbacks.errors == []
    copies = {
        path: _sha256(path) for path in _files(evidence.output_dir)
        if _sha256(path) in (_sha256(database), _sha256(Path(f"{database}-journal")))
    }
    assert sorted(path.name.endswith("-journal") for path in copies) == [False, True], copies

    ingestion = _ingest(case, evidence, case_context, evidence_conn)

    assert ingestion.errors == []
    assert _row_count(evidence_conn, case.table, case_context.evidence_id) > 0
    # The copies of the database and of its journal are as they were copied
    assert {path: _sha256(path) for path in copies} == copies
    assert list(temp_root.iterdir()) == []
    assert any("Hot rollback journal" in warning for warning in warnings), warnings


def test_firefox_key_database_gets_its_journal_files(evidence, case_context, evidence_conn):
    """key4.db is copied, not read; as an SQLite database it gets its -wal beside the copy too."""
    case = next(case for case in CASES if case.name == "firefox_autofill")
    key_source = evidence.scratch / "key4-source.db"
    conn = sqlite3.connect(key_source)
    conn.execute("CREATE TABLE metaData (id TEXT PRIMARY KEY, item1, item2)")
    conn.execute("INSERT INTO metaData VALUES ('password', x'00', x'00')")
    conn.commit()
    conn.close()
    key_db = evidence.root / FIREFOX / "key4.db"
    key_db.parent.mkdir(parents=True, exist_ok=True)
    wal_only_database(key_source, key_db)
    _write_evidence(case, evidence, case_context, evidence_conn, wal_only=False)

    extraction = _extract(case, evidence, case_context, evidence_conn)

    assert extraction.errors == []
    wal = Path(f"{key_db}-wal")
    wal_copies = [path for path in _files(evidence.output_dir) if _sha256(path) == _sha256(wal)]
    assert len(wal_copies) == 1 and wal_copies[0].name.endswith("key4-wal"), wal_copies
    assert _sha256(wal_copies[0].with_name(wal_copies[0].name[:-4])) == _sha256(key_db)
    entry = _entry_of(_manifests(evidence.output_dir), f"{FIREFOX}/key4.db-wal")
    assert entry is not None and entry.get("sha256") == _sha256(wal)


# ------------------------------------------------------- completeness of CASES
def _package_opens_sqlite(name: str) -> bool:
    package_dir = Path(inspect.getfile(type(registry().get(name)))).parent
    return any(_OPENS_SQLITE.search(path.read_text(encoding="utf-8")) for path in package_dir.rglob("*.py"))


def _opened_path(database) -> Optional[Path]:
    text = str(database)
    if text.startswith("file:"):
        # "file:<path>?..." or an encoded "file:///<path>?..."
        parts = urlsplit(text)
        text = unquote(parts.path) if text.startswith("file://") else text[len("file:"):].split("?", 1)[0]
    if not text or text == ":memory:":
        return None
    return Path(text).resolve()


NAMES = sorted(registry().list_names())


@pytest.mark.parametrize("name", NAMES)
def test_every_extractor_that_reads_sqlite_has_a_case(name, template_case, tmp_path, monkeypatch):  # noqa: F811
    """By its source, or by what its ingestion of its re-ingestion fixture opens."""
    covered = {case.name for case in CASES}
    assert not covered & set(NOT_EVIDENCE_DATABASES)
    reads_sqlite = _package_opens_sqlite(name)

    if not reads_sqlite:
        case_dir = tmp_path / "case"
        shutil.copytree(template_case, case_dir)
        manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
        try:
            conn = manager.get_evidence_conn(REINGEST_EVIDENCE_ID, "evidence")
            output_dir = (tmp_path / "output").resolve()
            output_dir.mkdir()
            extra = FIXTURES[name].build(output_dir, monkeypatch) or {}
            if extra.get("prepare"):
                extra["prepare"](conn)
            opened: List[Path] = []
            real_connect = sqlite3.connect

            def spy(database, *args, **kwargs):
                path = _opened_path(database)
                if path is not None:
                    opened.append(path)
                return real_connect(database, *args, **kwargs)

            monkeypatch.setattr(sqlite3, "connect", spy)
            config = {"evidence_label": "evidence", "evidence_id": REINGEST_EVIDENCE_ID, **extra.get("config", {})}
            type(registry().get(name))().run_ingestion(output_dir, conn, REINGEST_EVIDENCE_ID, config, Callbacks())
            monkeypatch.setattr(sqlite3, "connect", real_connect)
            reads_sqlite = any(output_dir in path.parents for path in opened)
        finally:
            manager.close_all()

    if reads_sqlite:
        assert name in covered or name in NOT_EVIDENCE_DATABASES, (
            f"{name} reads an SQLite file: add a WalCase, or a reason to NOT_EVIDENCE_DATABASES"
        )
    else:
        assert name not in covered and name not in NOT_EVIDENCE_DATABASES, (
            f"{name} reads no SQLite file: take it off the list"
        )
