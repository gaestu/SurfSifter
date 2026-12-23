"""Chromium Extensions: a manifest, an entry of a state file and an extension
that cannot be read are reported and do not cost the others (#233)."""
from __future__ import annotations

import hashlib
import json
import tracemalloc
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.extensions import ChromiumExtensionsExtractor, _discovery
from extractors.browser.chromium.extensions._discovery import (
    _parse_extension_manifest,
    discover_browser_extensions,
)
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    patch_open_ewf_partition,
    write_file,
)
from tests.fixtures.files_not_read import FORGED, RunLog

PROFILE = "Users/A/AppData/Local/Google/Chrome/User Data/Default"
PREFS = f"{PROFILE}/Preferences"
GOOD_ID, OTHER_ID = "a" * 32, "b" * 32
MANIFEST = {"name": "Good", "version": "1.0", "manifest_version": 3, "permissions": ["storage"]}


def _path(extension_id: str) -> str:
    return f"{PROFILE}/Extensions/{extension_id}/1.0_0/manifest.json"


class Case:
    def __init__(self, tmp_path, monkeypatch, evidence_db, context) -> None:
        self.conn, self.context = evidence_db, context
        self.roots = make_partition_roots(tmp_path, count=1)
        self.output = tmp_path / "output"
        patch_open_ewf_partition(monkeypatch, self.roots)
        search_only(monkeypatch, "chromium_extensions", ("chrome",))
        self.config = {"evidence_id": context.evidence_id, "evidence_label": context.evidence_label,
                       "evidence_conn": evidence_db}
        self.write(_path(GOOD_ID), MANIFEST)

    def write(self, path: str, content) -> None:
        data = content if isinstance(content, bytes) else json.dumps(content).encode()
        write_file(self.roots[1], path, data)
        add_to_file_list(self.conn, self.context.evidence_id, f"/{path}", 1)

    def extract(self) -> dict:
        self.log = RunLog()
        ChromiumExtensionsExtractor().run_extraction(
            PartitionFS(self.roots[1], 1, EWF_PATHS), self.output, self.config, self.log)
        return json.loads((self.output / "manifest.json").read_text())

    def ingest(self):
        self.log = RunLog()
        return ChromiumExtensionsExtractor().run_ingestion(
            self.output, self.conn, self.context.evidence_id, self.config, self.log)

    def rows(self, columns: str) -> list:
        return [tuple(row) for row in self.conn.execute(
            f"SELECT {columns} FROM browser_extensions ORDER BY extension_id")]

    @property
    def warnings(self) -> list:
        return [message for level, message in self.log.lines if level == "warning"]


@pytest.fixture
def case(tmp_path, monkeypatch, evidence_db, case_context):
    return Case(tmp_path, monkeypatch, evidence_db, case_context)


def test_a_run_without_a_fault(case):
    manifest = case.extract()
    assert manifest["status"] == "ok" and manifest["notes"] == [] and case.warnings == []
    result = case.ingest()
    assert result.status == "success" and result.counts["failed_files"] == 0


@pytest.mark.parametrize("content, error", [
    (b"{", "Expecting property name"),
    (b"", "Expecting value"),
    (b"[]", "the content of the file is a list, not an object"),
    # Python 3.13 has another text for this one than 3.12
    (b'{"name": "Other",}', "line 1 column"),
    (b"[" * 200_000, "recursion"),
], ids=["cut", "empty", "list", "comma", "nested"])
def test_a_manifest_that_cannot_be_read(case, content, error):
    case.write(_path(OTHER_ID), content)

    manifest = case.extract()

    assert manifest["status"] == "partial"
    assert [ext["extension_id"] for ext in manifest["extensions"]] == [GOOD_ID]
    [note] = [note for note in manifest["notes"] if "schema warnings" not in note]
    assert note.startswith("The extension is missing, its manifest could not be read:")
    assert OTHER_ID in note and "(partition 1)" in note and error in note
    assert note in case.warnings
    # It was read: its copy is there with its hashes
    [entry] = [entry for entry in manifest["files"] if entry.get("parse_error")]
    assert entry["source_path"].lstrip("/") == _path(OTHER_ID) and error in entry["parse_error"]
    assert (entry["type"], entry["artifact_type"], entry["partition_index"]) == ("manifest", "extension_manifest", 1)
    assert (case.output / entry["path"]).read_bytes() == content
    assert (entry["size_bytes"], entry["sha256"]) == (len(content), hashlib.sha256(content).hexdigest())
    assert "copy_status" not in entry
    # ... and in the list of the extracted files
    [audited] = case.conn.execute(
        "SELECT status, sha256 FROM extracted_files WHERE dest_filename = ?", (entry["path"],))
    assert tuple(audited) == ("ok", entry["sha256"])


def _failing_read(monkeypatch, path: str) -> None:
    read = _discovery.read_listed_file

    def fail(evidence_fs, path_str, *args):
        if path in path_str:
            raise OSError("bad sector")
        return read(evidence_fs, path_str, *args)

    monkeypatch.setattr(_discovery, "read_listed_file", fail)


def test_a_manifest_that_gives_no_bytes(case, monkeypatch):
    case.write(_path(OTHER_ID), MANIFEST)
    _failing_read(monkeypatch, _path(OTHER_ID))

    manifest = case.extract()

    assert manifest["status"] == "partial"
    [entry] = [entry for entry in manifest["files"] if entry.get("copy_status") == "error"]
    assert entry["error"] == "the file could not be read: bad sector"
    assert "path" not in entry and "sha256" not in entry


def test_a_manifest_that_cannot_be_copied(case, monkeypatch):
    case.write(_path(OTHER_ID), b"{")
    write_bytes = Path.write_bytes

    def fail(path, data):
        if path.name.endswith("_manifest.json"):
            raise OSError("disk full")
        return write_bytes(path, data)

    monkeypatch.setattr(Path, "write_bytes", fail)

    [entry] = [entry for entry in case.extract()["files"] if entry.get("copy_status") == "error"]
    assert "Expecting property name" in entry["error"] and "could not be copied: disk full" in entry["error"]
    assert "sha256" not in entry


def test_only_a_manifest_that_cannot_be_read(case):
    """The run names the manifest once, not also as a file not found."""
    (case.roots[1] / _path(GOOD_ID)).write_bytes(b"{")
    manifest = case.extract()
    assert manifest["status"] == "partial" and manifest["extensions"] == []
    assert [entry["type"] for entry in manifest["files"]] == ["manifest"]


def test_the_content_of_the_manifests_is_not_kept_together(case):
    contents = [bytes([65 + n]) * 5_000_000 for n in range(6)]
    for number, content in enumerate(contents):
        case.write(_path(chr(98 + number) * 32), content)
    tracemalloc.start()
    try:
        manifest = case.extract()
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    copies = {entry["path"]: (case.output / entry["path"]).read_bytes() for entry in manifest["files"] if "parse_error" in entry}
    assert sorted(copies.values()) == contents
    assert peak < 20_000_000


def test_a_manifest_found_twice_is_recorded_once(case):
    """Two searches (a browser and an embedded root) can give the same file."""
    case.write(_path(OTHER_ID), b"{")
    fs = PartitionFS(case.roots[1], 1, EWF_PATHS)
    unread, copied = {}, []
    for _ in range(2):
        discover_browser_extensions(
            fs, "chrome", RunLog(), unread_manifests=unread, copy_unread=lambda *args: copied.append(args) or {})
    assert len(unread) == len(copied) == 1


def test_a_byte_order_mark_is_no_fault(case):
    case.write(_path(OTHER_ID), b"\xef\xbb\xbf" + json.dumps(MANIFEST).encode())
    manifest = case.extract()
    assert manifest["status"] == "ok" and len(manifest["extensions"]) == 2


@pytest.mark.parametrize("changes, stored, reason", [
    ({"name": 5}, ("Unknown", 3, '["storage"]'), "TypeError: name is a number, not a text"),
    ({"manifest_version": "new"}, ("Good", None, '["storage"]'), "ValueError: manifest_version: the value is no integer"),
    ({"permissions": {"a": 1}}, ("Good", 3, None), "TypeError: permissions is an object, not a list"),
    ({"update_url": 5}, ("Good", 3, '["storage"]'), "TypeError: update_url is a number, not a text"),
    # json.loads reads it; writing it into the manifest ended the whole run
    ({"background": json.loads("[" * 3000 + "]" * 3000)}, ("Good", 3, '["storage"]'),
     "ValueError: background: it is nested deeper than 100 levels"),
    ({"new_key": 1, "manifest_version": json.loads("[" * 3000 + "]" * 3000)}, ("Good", None, '["storage"]'),
     "TypeError: manifest_version is a list, not an integer"),
], ids=["name", "version", "permissions", "update_url", "nested", "nested_version"])
def test_a_value_that_cannot_be_used_does_not_cost_the_extension(case, changes, stored, reason):
    case.write(_path(OTHER_ID), {**MANIFEST, **changes})

    manifest = case.extract()

    assert manifest["status"] == "partial"
    [warning] = case.warnings
    assert warning.startswith("The extension manifest could not be read in full:") and OTHER_ID in warning
    assert warning.endswith(f"manifest: 1 value(s) of kept extension not read, the first: {reason}")
    assert not [entry for entry in manifest["files"] if entry.get("copy_status") == "error"]
    assert case.ingest().status == "success"
    assert case.rows("name, manifest_version, permissions")[1] == stored


def test_permissions_with_parameters(case):
    """A Chrome App gives a permission with parameters as an object."""
    permissions = ["storage", {"fileSystem": ["write"]}, {"webRequest": []}, "https://*.example/*"]
    case.write(_path(OTHER_ID), {**MANIFEST, "manifest_version": 2, "permissions": permissions})

    assert case.extract()["status"] == "ok"
    assert case.ingest().status == "success"

    stored, hosts, risk = case.rows("permissions, host_permissions, risk_factors")[1]
    assert json.loads(stored) == permissions
    assert json.loads(hosts) == ["https://*.example/*"]
    assert "webRequest" in risk


def test_one_extension_that_cannot_be_ingested_does_not_cost_the_others(case):
    case.write(_path(OTHER_ID), MANIFEST)
    case.extract()
    path = case.output / "manifest.json"
    manifest = json.loads(path.read_text())
    [bad] = [ext for ext in manifest["extensions"] if ext["extension_id"] == OTHER_ID]
    bad["install_location"] = {"a": 1}
    path.write_text(json.dumps(manifest))

    result = case.ingest()

    assert case.rows("extension_id") == [(GOOD_ID,)]
    [error] = case.log.errors
    assert OTHER_ID in error and _path(OTHER_ID) in error
    assert result.status == "partial" and result.counts["failed_files"] == 1


def test_texts_sqlite_cannot_store(case):
    case.write(_path(OTHER_ID), {**MANIFEST, "name": "a\ud800", "k\ud800": 1})
    case.extract()
    warnings = "SELECT item_name FROM extraction_warnings WHERE item_name LIKE 'k%'"
    assert [row[0] for row in case.conn.execute(warnings)] == ["k\\ud800"]
    assert case.ingest().status == "success" and case.log.errors == []
    assert case.rows("name") == [("Good",), ("a\\ud800",)]
    assert [row[0] for row in case.conn.execute(warnings)] == ["k\\ud800"]


def test_the_texts_of_the_evidence_stay_on_one_line(case):
    case.write(_path(OTHER_ID), {**MANIFEST, "name": "x\n" + FORGED})
    case.write(PREFS, {"extensions": {"settings": {GOOD_ID: {"state": 0}, f"x\n{FORGED}": 5}}})
    case.write(f"{PROFILE}/Extensions/{'c' * 32}/1.0_0\n{FORGED}/manifest.json", b"{")
    case.extract()
    assert len(case.warnings) == 2
    assert not [warning for warning in case.warnings if "\n" in warning]


@pytest.mark.parametrize("entry", [5, ["x"]])
def test_an_entry_of_a_state_file_that_cannot_be_read(case, entry):
    case.write(_path(OTHER_ID), MANIFEST)
    case.write(PREFS, {"extensions": {"settings": {GOOD_ID: {"state": 0}, OTHER_ID: entry}}})

    manifest = case.extract()

    assert manifest["status"] == "partial"
    assert {ext["extension_id"]: ext["enabled"] for ext in manifest["extensions"]} == {GOOD_ID: 0, OTHER_ID: None}
    [warning] = case.warnings
    assert warning.startswith("The state of some extensions could not be taken from Preferences")
    assert "extensions.settings: 1 entry(s) not read, the first: the entry is" in warning


@pytest.mark.parametrize("changes, reason", [
    ({"install_time": "soon"}, "ValueError: install_time: the value is no integer"),
    ({"last_update_time": []}, "TypeError: last_update_time is a list, not an integer"),
    ({"granted_permissions": json.loads("[" * 3000 + "]" * 3000)},
     "ValueError: granted_permissions: it is nested deeper than 100 levels"),
])
def test_a_value_of_a_state_entry_that_cannot_be_used(case, changes, reason):
    case.write(PREFS, {"extensions": {"settings": {GOOD_ID: {"state": 0, **changes}}}})
    manifest = case.extract()
    assert manifest["status"] == "partial"
    assert [ext["enabled"] for ext in manifest["extensions"]] == [0]
    [warning] = case.warnings
    assert warning.endswith(f"extensions.settings: 1 value(s) of kept entry(s) not read, the first: {reason}")


def test_without_a_list_the_manifests_go_to_the_run_log(case):
    case.write(_path(OTHER_ID), b"{")
    log = RunLog()
    found = discover_browser_extensions(PartitionFS(case.roots[1], 1, EWF_PATHS), "chrome", log)
    assert [ext["extension_id"] for ext in found] == [GOOD_ID]
    [(_, warning)] = [line for line in log.lines if line[0] == "warning"]
    assert OTHER_ID in warning


def test_without_the_collector_the_parser_is_strict():
    with pytest.raises(PartNotRead, match="name is a number"):
        _parse_extension_manifest(
            json.dumps({**MANIFEST, "name": 5}).encode(), f"/{_path(OTHER_ID)}", "chrome")
