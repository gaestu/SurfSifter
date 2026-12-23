"""Firefox Cookies and Downloads: a database that cannot be copied is named in
the log of the run and in the manifest, and the ingestion passes over it (#233)."""
from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from extractors.browser.firefox.cookies import FirefoxCookiesExtractor
from extractors.browser.firefox.cookies import extractor as cookies_module
from extractors.browser.firefox.downloads import FirefoxDownloadsExtractor
from extractors.browser.firefox.downloads import extractor as downloads_module
from tests.fixtures.file_list_discovery import add_to_file_list
from tests.fixtures.files_not_read import RunLog, not_read_run  # noqa: F401 - not_read_run is a fixture

PROFILES = "/Users/a/AppData/Roaming/Mozilla/Firefox/Profiles/"


class _Image:
    source_path = "/test/image.e01"
    fs_type = "NTFS"


@pytest.mark.parametrize(("make", "module", "name", "table"), [
    (FirefoxCookiesExtractor, cookies_module, "cookies.sqlite", "cookies"),
    (FirefoxDownloadsExtractor, downloads_module, "places.sqlite", "browser_downloads"),
])
def test_a_database_that_cannot_be_copied(
    not_read_run, monkeypatch, make, module, name: str, table: str,  # noqa: F811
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
    monkeypatch.setattr(module, "read_listed_file", refuse)
    log = RunLog()
    run.extractor.run_extraction(
        _Image(), run.output_dir, {
            "evidence_id": evidence_id, "evidence_conn": run.evidence_db,
            "evidence_label": run.case_context.evidence_label,
        }, log,
    )

    manifest = json.loads((Path(run.output_dir) / "manifest.json").read_text())
    logged = [message for level, message in log.lines if level == "warning"]
    note = f"Failed to copy {manifest['files'][0]['logical_path']} (partition 2): input/output error"
    assert note in logged and note in manifest["notes"]
    assert manifest["status"] == "partial"
    [entry] = manifest["files"]
    assert (entry["copy_status"], entry["extracted_path"], entry["error_message"]) == (
        "error", None, "input/output error")
    assert run.rows("SELECT status, error_message FROM extracted_files") == [("error", "input/output error")]

    run.ingest()
    assert run.log.errors == []
    assert run.run_log_warnings == ["Skipping failed extraction: input/output error"]
    assert run.inventory == {}
    assert run.rows(f"SELECT * FROM {table}") == []
