"""Ingesting a run again leaves one Browser Inventory row per file (issue #95).

Every extractor writes one ``browser_cache_inventory`` row per extracted file
when it ingests a run. Before #95 only Firefox Cache and Safari Cache deleted
the run's rows first, so each further *Ingest Results* added another row per
file. Now the ingestion frame removes the extractor's rows of the run before
it writes the rows.

The extractors are found in the source: every package under ``src/extractors``
that calls ``insert_browser_inventory``. Each one ingests a run twice and must
have the same rows afterwards. Most ingest a generic manifest whose files are
not valid databases: the inventory row is written before the file is parsed.
``MANIFESTS`` holds the keys an extractor needs beyond that; Safari Cache and
Safari Favicons need valid files and get them from their own tests' helpers.
An extractor that writes no row for its manifest fails the test, so a new
extractor needs an entry here.
"""
from __future__ import annotations

import importlib
import inspect
import json
import re
from pathlib import Path

import pytest

from core.database import DatabaseManager, insert_browser_inventory
from extractors.base import BaseExtractor
from tests.extractors.browser.safari.cache.test_ingestion import _create_cache_db
from tests.extractors.test_favicon_counts import _Callbacks, _png_bytes, _safari_run

EXTRACTORS_DIR = Path(__file__).resolve().parents[2] / "src" / "extractors"
RUN_ID = "20260101T000000_run00095"
OTHER_RUN_ID = "20260101T000000_other095"
TIMESTAMP = "2026-01-01T00:00:00+00:00"
EVIDENCE_ID = 1
OTHER_EVIDENCE_ID = 2


def _inventory_packages() -> list[str]:
    """Dotted names of the extractor packages that write inventory rows."""
    packages = set()
    for path in EXTRACTORS_DIR.rglob("*.py"):
        if "insert_browser_inventory(" in path.read_text(encoding="utf-8"):
            parts = path.parent.relative_to(EXTRACTORS_DIR.parent).parts
            packages.add(".".join(parts))
    return sorted(packages)


def _extractor_class(package: str) -> type[BaseExtractor]:
    module = importlib.import_module(package)
    # A package may export its class under a second name as well
    classes = list({
        obj for obj in vars(module).values()
        if inspect.isclass(obj) and issubclass(obj, BaseExtractor) and obj is not BaseExtractor
    })
    assert len(classes) == 1, f"{package} exports {classes}"
    return classes[0]


def _file_entry(directory: Path, index: int) -> dict:
    """A manifest entry with the keys the extractors read, for an invalid file."""
    path = directory / f"file{index}.db"
    path.write_bytes(b"not a database " * 10)
    return {
        "extracted_path": path.name,
        "local_path": str(path),
        "local_filename": path.name,
        "path": str(path),
        "filename": path.name,
        "logical_path": f"C:/Users/A/AppData/file{index}.db",
        "source_path": f"/Users/A/AppData/file{index}.db",
        "browser": "chrome",
        "profile": "Default",
        "partition_index": 1,
        "fs_type": "NTFS",
        "file_type": "database",
        "artifact_type": "history",
        "container_type": "history",
        "db_type": "history",
        "md5": "0" * 32,
        "sha256": "0" * 64,
        "size_bytes": 150,
        "file_size_bytes": 150,
        "success": True,
        "copy_status": "ok",
    }


# Keys beyond the generic entry, by "<family>.<artifact>".
#   entry: replaces keys of each file entry
#   manifest: more keys of the manifest itself
#   files_key: the manifest key of the file list
#   run_dir: the manifest is in a folder named after the run
#   absolute: extracted_path is an absolute path
#   output_relative: extracted_path is relative to the output folder, so it
#       holds the run folder (#174)
MANIFESTS: dict[str, dict] = {
    "chromium.cache": {"run_dir": True, "output_relative": True, "entry": {"artifact_type": "cache_simple"}},
    "firefox.cache": {"run_dir": True, "entry": {"artifact_type": "cache_firefox", "browser": "firefox"}},
    "firefox.extensions": {"entry": {"browser": "firefox", "filename": "extensions.json"},
                           "manifest": {"extractor": "firefox_extensions"}},
    "firefox.permissions": {"absolute": True},
    "firefox.profiles": {"entry": {"browser": "firefox", "file_type": "containers_json"}},
    "firefox.storage": {
        "files_key": "storage_locations",
        "entry": {"browser": "firefox", "storage_type": "local_storage", "storage_format": "modern_ls"},
    },
    "safari.bookmarks": {"entry": {"browser": "safari"}},
    "safari.cookies": {"entry": {"browser": "safari"}},
    "safari.downloads": {"entry": {"browser": "safari"}},
    "safari.extensions": {"entry": {"browser": "safari", "artifact_type": "extensions_plist"}},
    "safari.history": {"entry": {"browser": "safari", "artifact_type": "history_db"}},
    "safari.reading_list": {"entry": {"browser": "safari", "artifact_type": "reading_list_plist"}},
    "safari.sessions": {"entry": {"browser": "safari", "artifact_type": "sessions_plist"}},
    "safari.storage": {
        "files_key": "storage_locations",
        "entry": {"browser": "safari", "storage_type": "local_storage", "origin": "https://a.example"},
    },
    "safari.top_sites": {"entry": {"browser": "safari", "artifact_type": "top_sites_plist"}},
}


def _generic_run(output_dir: Path, spec: dict, *, with_run_id: bool = True) -> None:
    run_dir = output_dir / RUN_ID if spec.get("run_dir") else output_dir
    run_dir.mkdir(parents=True, exist_ok=True)
    files = []
    for index in range(2):
        entry = _file_entry(run_dir, index)
        entry.update(spec.get("entry", {}))
        if spec.get("absolute"):
            entry["extracted_path"] = str(run_dir / entry["extracted_path"])
        elif spec.get("output_relative"):
            entry["extracted_path"] = (run_dir / entry["extracted_path"]).relative_to(output_dir).as_posix()
        files.append(entry)
    manifest = {
        "status": "ok",
        "extraction_timestamp_utc": TIMESTAMP,
        spec.get("files_key", "files"): files,
        **spec.get("manifest", {}),
    }
    if with_run_id:
        manifest["run_id"] = RUN_ID
    (run_dir / "manifest.json").write_text(json.dumps(manifest))


def _safari_cache_run(output_dir: Path) -> None:
    run_dir = output_dir / RUN_ID
    files = []
    for user in ("alice", "bob"):
        cache_db = run_dir / user / "Cache.db"
        cache_db.parent.mkdir(parents=True)
        _create_cache_db(cache_db)
        files.append({
            "artifact_type": "cache_db",
            "local_path": str(cache_db),
            "source_path": f"Users/{user}/Library/Caches/com.apple.Safari/Cache.db",
            "user": user,
            "size_bytes": cache_db.stat().st_size,
        })
    (run_dir / "manifest.json").write_text(json.dumps({
        "run_id": RUN_ID,
        "status": "ok",
        "extraction_timestamp_utc": TIMESTAMP,
        "files": files,
    }))


def _build_run(package: str, output_dir: Path) -> None:
    key = package.split(".", 2)[-1] if package.startswith("extractors.browser.") else package.rsplit(".", 1)[-1]
    if key == "safari.cache":
        _safari_cache_run(output_dir)
    elif key == "safari.favicons":
        _safari_run(output_dir, RUN_ID, _png_bytes())
    else:
        _generic_run(output_dir, MANIFESTS.get(key, {}))


def _rows(conn, evidence_id: int = EVIDENCE_ID, run_id: str = RUN_ID) -> list[tuple]:
    return sorted(
        tuple(row) for row in conn.execute(
            "SELECT artifact_type, extracted_path, logical_path FROM browser_cache_inventory"
            " WHERE evidence_id = ? AND run_id = ?",
            (evidence_id, run_id),
        )
    )


def _add_row(conn, evidence_id: int, run_id: str, artifact_type: str) -> None:
    insert_browser_inventory(
        conn,
        evidence_id=evidence_id,
        browser="chrome",
        artifact_type=artifact_type,
        run_id=run_id,
        extracted_path=f"{run_id}/{artifact_type}",
        extraction_status="ok",
        extraction_timestamp_utc=TIMESTAMP,
        logical_path=f"C:/{artifact_type}",
    )


@pytest.fixture
def evidence_conn(tmp_path):
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    manager = DatabaseManager(case_dir, case_db_path=case_dir / "test_surfsifter.sqlite")
    conn = manager.get_evidence_conn(EVIDENCE_ID, "evidence")
    yield conn
    manager.close_all()


def _ingest(extractor: BaseExtractor, output_dir: Path, conn) -> None:
    extractor.run_ingestion(output_dir, conn, EVIDENCE_ID, {"evidence_label": "evidence"}, _Callbacks())


def test_inventory_packages_are_found():
    packages = _inventory_packages()
    assert "extractors.browser.firefox.transport_security" in packages
    assert "extractors.browser.ie_legacy.history" in packages
    assert len(packages) > 40


@pytest.mark.parametrize("package", _inventory_packages())
def test_ingesting_a_run_again_keeps_one_row_per_file(package, tmp_path, evidence_conn):
    output_dir = tmp_path / "output"
    _build_run(package, output_dir)
    # Rows of another run and of another evidence with the same run id
    for evidence_id, run_id in ((EVIDENCE_ID, OTHER_RUN_ID), (OTHER_EVIDENCE_ID, RUN_ID)):
        for artifact_type in ("history", "cookies", "cache_firefox"):
            _add_row(evidence_conn, evidence_id, run_id, artifact_type)
    others = (_rows(evidence_conn, run_id=OTHER_RUN_ID), _rows(evidence_conn, evidence_id=OTHER_EVIDENCE_ID))
    extractor = _extractor_class(package)()

    _ingest(extractor, output_dir, evidence_conn)
    first = _rows(evidence_conn)
    assert first, f"{package} wrote no inventory row; add its manifest keys to MANIFESTS"
    assert len(first) == len(set(first))

    _ingest(extractor, output_dir, evidence_conn)

    assert _rows(evidence_conn) == first
    assert (_rows(evidence_conn, run_id=OTHER_RUN_ID), _rows(evidence_conn, evidence_id=OTHER_EVIDENCE_ID)) == others


WEBCACHE_PACKAGES = [
    "extractors.browser.ie_legacy.cache_metadata",
    "extractors.browser.ie_legacy.cookies",
    "extractors.browser.ie_legacy.downloads",
    "extractors.browser.ie_legacy.history",
]


@pytest.mark.parametrize("again", WEBCACHE_PACKAGES)
def test_webcache_extractors_share_the_run_but_not_the_rows(again, tmp_path, evidence_conn):
    """The four WebCache extractors ingest one manifest and so one run id:
    ingesting one of them again leaves the rows of the other three alone."""
    output_dir = tmp_path / "ie_webcache"
    _generic_run(output_dir, {})
    extractors = {package: _extractor_class(package)() for package in WEBCACHE_PACKAGES}
    for extractor in extractors.values():
        _ingest(extractor, output_dir, evidence_conn)
    before = _rows(evidence_conn)
    assert sorted({row[0] for row in before}) == ["cache_metadata", "cookies", "downloads", "history"]
    assert len(before) == 8

    _ingest(extractors[again], output_dir, evidence_conn)

    assert _rows(evidence_conn) == before


def test_no_extractor_deletes_inventory_rows_with_its_own_sql():
    pattern = re.compile(r"DELETE\s+FROM\s+browser_cache_inventory", re.IGNORECASE)
    offenders = [
        str(path.relative_to(EXTRACTORS_DIR))
        for path in EXTRACTORS_DIR.rglob("*.py")
        if pattern.search(path.read_text(encoding="utf-8"))
    ]
    assert offenders == []


# Their run id falls back to "unknown" when the manifest has none
UNKNOWN_RUN_PACKAGES = [
    "extractors.browser.safari.bookmarks",
    "extractors.browser.safari.cookies",
    "extractors.browser.safari.downloads",
    "extractors.browser.safari.history",
    "extractors.browser.safari.sessions",
]


@pytest.mark.parametrize("again", UNKNOWN_RUN_PACKAGES)
def test_safari_runs_without_run_id_keep_each_others_rows(again, tmp_path, evidence_conn):
    """Manifests without a run id are ingested under "unknown": ingesting one
    of these extractors again leaves the rows of the others alone."""
    extractors = {}
    for package in UNKNOWN_RUN_PACKAGES:
        output_dir = tmp_path / package.rsplit(".", 1)[-1]
        _generic_run(output_dir, MANIFESTS[package.split(".", 2)[-1]], with_run_id=False)
        extractors[package] = (_extractor_class(package)(), output_dir)
    for extractor, output_dir in extractors.values():
        _ingest(extractor, output_dir, evidence_conn)
    before = _rows(evidence_conn, run_id="unknown")
    assert sorted({row[0] for row in before}) == ["bookmarks", "cookies", "downloads", "history", "sessions"]
    assert len(before) == 10

    extractor, output_dir = extractors[again]
    _ingest(extractor, output_dir, evidence_conn)

    assert _rows(evidence_conn, run_id="unknown") == before
