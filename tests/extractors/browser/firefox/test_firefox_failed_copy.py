"""Firefox Cookies, Downloads and Browser Storage: a database that cannot be copied is named in
the log of the run and in the manifest, and the ingestion passes over it (#233)."""
from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from extractors.browser.firefox.cookies import FirefoxCookiesExtractor
from extractors.browser.firefox.cookies import extractor as cookies_module
from extractors.browser.firefox.downloads import FirefoxDownloadsExtractor
from extractors.browser.firefox.downloads import extractor as downloads_module
from extractors.browser.firefox.storage import FirefoxBrowserStorageExtractor
from extractors.browser.firefox.storage import _discovery as storage_copy_module
from extractors.browser.firefox.storage import extractor as storage_module
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    patch_open_ewf_partition,
    write_file,
)
from tests.fixtures.files_not_read import RunLog, not_read_run  # noqa: F401 - not_read_run is a fixture

PROFILES = "/Users/a/AppData/Roaming/Mozilla/Firefox/Profiles/"


class _Image:
    source_path = "/test/image.e01"
    fs_type = "NTFS"


@pytest.mark.parametrize(("make", "module", "copy_module", "name", "table", "files_key"), [
    (FirefoxCookiesExtractor, cookies_module, cookies_module, "cookies.sqlite", "cookies", "files"),
    (FirefoxDownloadsExtractor, downloads_module, downloads_module, "places.sqlite", "browser_downloads", "files"),
    (FirefoxBrowserStorageExtractor, storage_module, storage_copy_module, "webappsstore.sqlite", "local_storage",
     "storage_locations"),
])
def test_a_database_that_cannot_be_copied(
    not_read_run, monkeypatch, make, module, copy_module, name: str, table: str, files_key: str,  # noqa: F811
) -> None:
    run = not_read_run(make())
    evidence_id = run.case_context.evidence_id
    path = f"{PROFILES}p.default/{name}"
    add_to_file_list(run.evidence_db, evidence_id, path, 2)

    @contextmanager
    def partition(_evidence_fs, _index):
        yield _Image()

    def refuse(*_args, **_kwargs):
        raise OSError("input/output error")

    monkeypatch.setattr(module, "open_listed_partition", partition)
    monkeypatch.setattr(copy_module, "read_listed_file", refuse)
    log = RunLog()
    run.extractor.run_extraction(
        _Image(), run.output_dir, {
            "evidence_id": evidence_id, "evidence_conn": run.evidence_db,
            "evidence_label": run.case_context.evidence_label,
        }, log,
    )

    manifest = json.loads((Path(run.output_dir) / "manifest.json").read_text())
    logged = [message for level, message in log.lines if level == "warning"]
    note = f"Failed to copy {manifest[files_key][0]['logical_path']} (partition 2): input/output error"
    assert note in logged and note in manifest["notes"]
    assert manifest["status"] == "partial"
    [entry] = manifest[files_key]
    assert (entry["copy_status"], entry["extracted_path"], entry["error_message"]) == (
        "error", None, "input/output error")
    assert run.rows("SELECT status, error_message FROM extracted_files") == [("error", "input/output error")]

    run.ingest()
    assert run.log.errors == []
    assert run.run_log_warnings == ["Skipping failed extraction: input/output error"]
    assert run.inventory == {}
    assert run.rows(f"SELECT * FROM {table}") == []


def _storage_run(run, monkeypatch, tmp_path, log):
    path = f"{PROFILES}p.default/webappsstore.sqlite"
    root = tmp_path / "partition2"
    for end, content in (("", b"database"), ("-wal", b"journal")):
        write_file(root, path.lstrip("/") + end, content)
        add_to_file_list(run.evidence_db, run.case_context.evidence_id, path + end, 2)
    patch_open_ewf_partition(monkeypatch, {2: root})
    run.extractor.run_extraction(
        PartitionFS(root, 2, EWF_PATHS), run.output_dir, {
            "evidence_id": run.case_context.evidence_id, "evidence_conn": run.evidence_db,
            "evidence_label": run.case_context.evidence_label,
        }, log,
    )
    return path, json.loads((run.output_dir / "manifest.json").read_text())


def test_storage_writes_the_audit_rows_of_its_copies(not_read_run, monkeypatch, tmp_path) -> None:  # noqa: F811
    """The database and the file that goes with it (up to v0.5.1-beta: no row)."""
    run = not_read_run(FirefoxBrowserStorageExtractor())
    path, manifest = _storage_run(run, monkeypatch, tmp_path, RunLog())
    assert manifest["status"] == "ok"
    [entry] = manifest["storage_locations"]
    assert "inode" in entry
    assert sorted(run.rows("SELECT source_path, status, partition_index, sha256 FROM extracted_files")) == [
        (path, "ok", 2, hashlib.sha256(b"database").hexdigest()),
        (f"{path}-wal", "ok", 2, hashlib.sha256(b"journal").hexdigest()),
    ]


def test_storage_names_a_file_that_fails_outside_of_the_copy(
    not_read_run, monkeypatch, tmp_path,  # noqa: F811
) -> None:
    def fail(*_args, **_kwargs):
        raise RuntimeError("no copy")

    monkeypatch.setattr(storage_module, "extract_storage_file", fail)
    run, log = not_read_run(FirefoxBrowserStorageExtractor()), RunLog()
    path, manifest = _storage_run(run, monkeypatch, tmp_path, log)
    assert log.errors == [f"Failed to extract {path}: no copy"]
    assert manifest["status"] == "partial" and manifest["storage_locations"] == []
