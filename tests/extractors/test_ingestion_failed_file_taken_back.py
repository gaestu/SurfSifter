"""A source file that fails in the middle of its writes leaves no row (#155).

The insert helpers commit on their own. Inside the ingestion frame a commit
closes a unit, so an extractor that took a failed file back with
``evidence_conn.rollback()`` kept the rows the file wrote before its last
commit. The extractors below write the rows of one file inside
``extractors._shared.file_unit.file_unit`` (or add a file's records to their
batch only when the whole file went through).

Each case ingests a run of the re-ingestion fixtures
(``tests/extractors/reingest_fixtures``) with at least two source files and
fails a write in the middle of one file: the ``nth`` write (INSERT, or the
UPDATE of its Browser Inventory row) after the file's inventory row. Then

* the artifact tables hold exactly the rows of an ingestion of the same run
  without that file (the files before and after it are kept);
* the file's inventory row is there and marked as failed;
* the ingestion ends ``partial`` and names what is missing.

A clean ingestion of the whole run must write more rows than the run without
the file, so the case shows the file's rows were written and taken back.
"""
from __future__ import annotations

import json
import re
import shutil
import sqlite3
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pytest

from core.database import DatabaseManager
from core.database.connection import HoldingConnection
from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import registry

EVIDENCE_ID = 1
INVENTORY = "browser_cache_inventory"
# Written once for the whole run, not per file
NOT_COMPARED = {"extraction_warnings"}
# Rows an extractor writes for a file from the manifest alone, also for a
# file it could not read
FROM_THE_MANIFEST = {
    # the origin URL of every storage location, as for a location whose copy failed
    "safari_storage": {"urls"},
}

# name: (copy the run's first file so the run has two, the failing file by
# the order of its inventory row (1-based), the write of that file that fails)
CASES: Dict[str, Tuple[bool, int, int]] = {
    # IE / Legacy Edge
    "ie_history": (True, 2, 2),             # history rows, then its URLs
    "ie_downloads": (True, 2, 2),           # downloads, then their URLs
    "ie_cookies": (True, 2, 2),             # the second cookie row
    "ie_cache_metadata": (True, 2, 2),      # URLs, then the inventory update
    "ie_inetcookies": (True, 2, 2),         # the second cookie row
    "ie_dom_storage": (True, 2, 2),         # the second storage row
    "ie_favorites": (False, 2, 2),          # bookmark, then the inventory update
    # An entry that cannot be written is left out and the file ends
    # "partial" (#138); the inventory update after both entries fails the file
    "edge_reading_list": (True, 2, 3),
    "edge_legacy_container": (False, 1, 2),  # history container: history rows, then URLs
    # Safari
    "safari_sessions": (False, 1, 2),       # windows, then tabs
    "safari_storage": (False, 2, 3),        # IndexedDB database, its entries, the inventory update
    "safari_cache": (True, 2, 3),           # picture, URLs, the inventory update
    # Safari extractors that write all files in one batch at the end: the
    # records of a file join the batch only when the file went through
    "safari_history": (True, 2, 1),
    "safari_cookies": (True, 2, 1),
    "safari_bookmarks": (True, 2, 1),
    "safari_downloads": (True, 2, 1),
    # Carvers
    "browser_carver": (False, 1, 2),        # history rows, then the inventory update
}


class Callbacks:
    def __init__(self):
        self.errors: List[str] = []

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, *args, **kwargs):
        pass

    def on_error(self, error="", details=""):
        self.errors.append(f"{error} {details}".strip())

    def on_progress(self, *args, **kwargs):
        pass

    def is_cancelled(self):
        return False


# ---------------------------------------------------------------- a failing write
_INSERT = re.compile(r"\s*INSERT\b.*?\bINTO\s+[\"`\[]?(\w+)", re.IGNORECASE | re.DOTALL)
_UPDATE = re.compile(r"\s*UPDATE\s+(?:OR\s+\w+\s+)?[\"`\[]?(\w+)", re.IGNORECASE)


class FailInFile:
    """Fails the ``nth`` write after the ``file``-th inventory row is inserted."""

    def __init__(self, file: Optional[int] = None, nth: int = 0):
        self.file = file
        self.nth = nth
        self.files = 0
        self.armed = False
        self.after = 0
        self.failed: Optional[str] = None

    def before(self, sql) -> None:
        if self.file is None or not isinstance(sql, str):
            return
        insert = _INSERT.match(sql)
        if insert and insert.group(1) == INVENTORY:
            self.files += 1
            if self.files == self.file:
                self.armed = True
            return
        if not self.armed or not (insert or _UPDATE.match(sql)):
            return
        self.after += 1
        if self.after == self.nth:
            self.armed = False
            self.failed = sql
            raise sqlite3.OperationalError("disk I/O error (test)")


class WatchedCursor(sqlite3.Cursor):
    def execute(self, sql, *args, **kwargs):
        self.connection.watch.before(sql)
        return super().execute(sql, *args, **kwargs)

    def executemany(self, sql, *args, **kwargs):
        self.connection.watch.before(sql)
        return super().executemany(sql, *args, **kwargs)


class WatchedConnection(HoldingConnection):
    """An evidence connection as the application opens it, with a failing write."""

    watch = FailInFile()

    def execute(self, sql, *args, **kwargs):
        self.watch.before(sql)
        return super().execute(sql, *args, **kwargs)

    def executemany(self, sql, *args, **kwargs):
        self.watch.before(sql)
        return super().executemany(sql, *args, **kwargs)

    def cursor(self, factory=WatchedCursor):
        return super().cursor(factory)


# ---------------------------------------------------------------- runs
@pytest.fixture(scope="module")
def template_case(tmp_path_factory) -> Path:
    """An empty case with a migrated evidence database, copied for each run."""
    case_dir = tmp_path_factory.mktemp("failed_file_template") / "case"
    case_dir.mkdir()
    manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
    manager.get_evidence_conn(EVIDENCE_ID, "evidence")
    manager.close_all()
    return case_dir


def _manifest_path(output_dir: Path) -> Path:
    paths = sorted(output_dir.rglob("manifest.json"))
    assert len(paths) == 1, paths
    return paths[0]


def _file_entries(manifest: dict) -> List[dict]:
    for key in ("browser_files", "storage_locations", "files"):
        if manifest.get(key):
            return manifest[key]
    raise AssertionError("the manifest names no file")


def _copy_first_file(output_dir: Path) -> None:
    """Name a copy of the run's first file as a second file of the run."""
    manifest_path = _manifest_path(output_dir)
    manifest = json.loads(manifest_path.read_text())
    entries = _file_entries(manifest)
    copy = json.loads(json.dumps(entries[0]))
    stored = {}
    for key in ("extracted_path", "local_path", "path"):
        value = copy.get(key)
        if not value:
            continue
        if value not in stored:
            source = Path(value) if Path(value).is_absolute() else output_dir / value
            target = source.parent / "copy" / source.name
            target.parent.mkdir(exist_ok=True)
            shutil.copy2(source, target)
            stored[value] = str(target) if Path(value).is_absolute() else target.relative_to(output_dir).as_posix()
        copy[key] = stored[value]
    for key in ("logical_path", "source_path"):
        if copy.get(key):
            copy[key] = f"{copy[key]}.copy"
    entries.append(copy)
    manifest_path.write_text(json.dumps(manifest))


def _leave_out_file(output_dir: Path, file: int) -> None:
    manifest_path = _manifest_path(output_dir)
    manifest = json.loads(manifest_path.read_text())
    del _file_entries(manifest)[file - 1]
    manifest_path.write_text(json.dumps(manifest))


def _count(conn, table: str) -> int:
    columns = {row[1] for row in conn.execute(f'PRAGMA table_info("{table}")')}
    if "evidence_id" not in columns:
        return conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
    return conn.execute(f'SELECT COUNT(*) FROM "{table}" WHERE evidence_id = ?', (EVIDENCE_ID,)).fetchone()[0]


class Run:
    """One ingestion of a fixture run on a fresh evidence database."""

    def __init__(self, name: str, root: Path, template_case: Path, monkeypatch, *,
                 copy_first: bool, leave_out: Optional[int] = None, fail: Optional[FailInFile] = None):
        self.name = name
        fixture = FIXTURES[name]
        root.mkdir()
        case_dir = root / "case"
        shutil.copytree(template_case, case_dir)
        manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
        db_path = manager.evidence_db_path(EVIDENCE_ID, "evidence")
        manager.close_all()

        output_dir = root / "output"
        output_dir.mkdir()
        extra = fixture.build(output_dir, monkeypatch) or {}
        if copy_first:
            _copy_first_file(output_dir)
        if leave_out is not None:
            _leave_out_file(output_dir, leave_out)

        conn = sqlite3.connect(db_path, check_same_thread=False, factory=WatchedConnection)
        conn.watch = fail or FailInFile()
        conn.execute("PRAGMA foreign_keys = ON")
        conn.row_factory = sqlite3.Row
        try:
            if extra.get("prepare"):
                extra["prepare"](conn)
            config = {"evidence_label": "evidence", "evidence_id": EVIDENCE_ID, **extra.get("config", {})}
            self.callbacks = Callbacks()
            extractor = type(registry().get(name))()
            self.result = extractor.run_ingestion(output_dir, conn, EVIDENCE_ID, config, self.callbacks)
            # Every table the extractor writes but the inventory
            tables = (set(extractor.ingestion_tables) | set(fixture.main_tables) | {"images"}) - {INVENTORY}
            tables -= NOT_COMPARED | FROM_THE_MANIFEST.get(name, set())
            self.counts = {table: _count(conn, table) for table in sorted(tables)}
            self.inventory = [
                tuple(row) for row in conn.execute(
                    f"SELECT ingestion_status FROM {INVENTORY} WHERE evidence_id = ? ORDER BY id", (EVIDENCE_ID,)
                )
            ]
        finally:
            conn.close()


@pytest.mark.parametrize("name", sorted(CASES))
def test_a_file_that_fails_in_the_middle_leaves_only_its_inventory_row(name, tmp_path, template_case, monkeypatch):
    copy_first, file, nth = CASES[name]

    whole = Run(name, tmp_path / "whole", template_case, monkeypatch, copy_first=copy_first)
    assert whole.result.status == "success", (whole.result, whole.callbacks.errors)
    without = Run(name, tmp_path / "without", template_case, monkeypatch, copy_first=copy_first, leave_out=file)
    assert without.result.status == "success", (without.result, without.callbacks.errors)
    # The file writes rows of its own: the case can show they are taken back
    assert sum(whole.counts.values()) > sum(without.counts.values()), (whole.counts, without.counts)

    fail = FailInFile(file, nth)
    failed = Run(name, tmp_path / "failed", template_case, monkeypatch, copy_first=copy_first, fail=fail)

    assert fail.failed is not None, "the write in the middle of the file was not reached"
    assert failed.result.status == "partial", (failed.result.status, failed.result.error)
    assert failed.result.missing or failed.callbacks.errors
    # No row of the failed file; the other files are all there
    assert failed.counts == without.counts, f"failed write: {fail.failed[:80]}"
    # Its inventory row is kept and marked as failed
    assert len(failed.inventory) == len(whole.inventory)
    statuses = [status for (status,) in failed.inventory]
    assert statuses[file - 1] in ("error", "failed"), statuses
    assert [s for i, s in enumerate(statuses) if i != file - 1] == [
        s for i, (s,) in enumerate(whole.inventory) if i != file - 1
    ]
