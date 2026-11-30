"""File list partitions on evidence without EWF paths (issue #79).

Directory evidence (``MountedFS``) is one filesystem: it has no partition
number, and no other partition of it can be opened. A file list row with a
partition number must therefore not be read from the directory: a file with
the same path there would be copied and recorded for a partition it was not
read from. Rows without a partition number describe the directory itself and
are read as before.

Every extractor that copies files found through the file list is run against
a real evidence database:

- numbered rows: nothing is copied, the skip is in the manifest and the log;
- rows without a number (NULL as a CSV import stores them, and -1): copied;
- both: the row without a number is copied, the numbered one skipped;
- control with stand-ins for the partitions of an EWF image: the other
  partition is opened and read, as before.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional

import pytest

from core.evidence_fs import MountedFS
from extractors._shared.file_list_discovery import NO_EWF_PATHS_REASON, discover_from_file_list
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    patch_open_ewf_partition,
    write_file,
)

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
FIREFOX = "Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abc123.default-release"
FIREFOX_LOCAL = "Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release"
SAFARI = "Users/alice/Library/Safari"
MS_LOCAL = "Users/alice/AppData/Local/Microsoft"
EDGE_LEGACY = "Users/alice/AppData/Local/Packages/Microsoft.MicrosoftEdge_8wekyb3d8bbwe/AC/MicrosoftEdge"

# Manifest keys that hold the entries of copied artifacts
ENTRY_KEYS = ("files", "xpi_files", "storage_locations", "extensions")


@dataclass
class Case:
    """One extractor with the evidence paths its discovery finds."""

    name: str
    paths: List[str]
    browsers: Optional[List[str]] = None
    # On an EWF image the extractor opens the partition the file list gives.
    # False for the extractors that read another partition's files from the
    # open partition (#90) and for Firefox Cache without icat (#92).
    opens_other_ewf_partition: bool = True
    # The same path on two partitions is kept once (Tor State, #90), so only
    # the first row reaches the partition check.
    keeps_a_path_once: bool = False
    extra: dict = field(default_factory=dict)


CASES = [
    Case("chromium_autofill", [f"{CHROME}/Web Data"], ["chrome"]),
    Case("chromium_bookmarks", [f"{CHROME}/Bookmarks"], ["chrome"]),
    Case("chromium_browser_storage", [
        f"{CHROME}/Local Storage/leveldb/000003.log",
        f"{CHROME}/Local Storage/leveldb/CURRENT",
    ], ["chrome"], opens_other_ewf_partition=False),
    Case("chromium_config", [f"{CHROME}/Preferences"], ["chrome"]),
    Case("chromium_cookies", [f"{CHROME}/Network/Cookies"], ["chrome"]),
    Case("chromium_downloads", [f"{CHROME}/History"], ["chrome"]),
    Case("chromium_embedded_artifacts", [
        "ProgramData/MyApp/cache/Cookies",
        "ProgramData/MyApp/cache/History",
        "ProgramData/MyApp/cache/debug.log",
    ], ["chrome"]),
    Case("chromium_extensions", [
        f"{CHROME}/Preferences",
        f"{CHROME}/Extensions/aaaabbbbccccddddeeeeffffgggghhhh/1.0_0/manifest.json",
    ], ["chrome"]),
    Case("chromium_favicons", [f"{CHROME}/Favicons"], ["chrome"]),
    Case("chromium_history", [f"{CHROME}/History"], ["chrome"]),
    Case("chromium_permissions", [f"{CHROME}/Preferences"], ["chrome"]),
    Case("chromium_sessions", [f"{CHROME}/Sessions/Session_13300000000000000"], ["chrome"]),
    Case("chromium_site_engagement", [f"{CHROME}/Preferences"], ["chrome"]),
    Case("chromium_sync_data", [f"{CHROME}/Preferences"], ["chrome"]),
    Case("chromium_transport_security", [f"{CHROME}/TransportSecurity"], ["chrome"]),
    Case("media_history", [f"{CHROME}/Media History"], ["chrome"]),
    Case("firefox_autofill", [f"{FIREFOX}/formhistory.sqlite"], ["firefox"]),
    Case("firefox_bookmarks", [f"{FIREFOX}/places.sqlite"], ["firefox"]),
    Case("firefox_browser_storage", [f"{FIREFOX}/webappsstore.sqlite"], ["firefox"],
         opens_other_ewf_partition=False),
    Case("firefox_config", [f"{FIREFOX}/prefs.js"], ["firefox"]),
    Case("firefox_cookies", [f"{FIREFOX}/cookies.sqlite"], ["firefox"]),
    Case("firefox_downloads", [f"{FIREFOX}/places.sqlite"], ["firefox"]),
    Case("firefox_extensions", [f"{FIREFOX}/extensions.json"], ["firefox"]),
    Case("firefox_favicons", [f"{FIREFOX}/favicons.sqlite"], ["firefox"]),
    Case("firefox_history", [f"{FIREFOX}/places.sqlite"], ["firefox"]),
    Case("firefox_permissions", [f"{FIREFOX}/permissions.sqlite"], ["firefox"],
         opens_other_ewf_partition=False),
    Case("firefox_sessions", [f"{FIREFOX}/sessionstore.jsonlz4"], ["firefox"],
         opens_other_ewf_partition=False),
    Case("firefox_sync_data", [f"{FIREFOX}/signedInUser.json"], ["firefox"]),
    Case("cache_firefox", [
        f"{FIREFOX_LOCAL}/cache2/entries/0123456789ABCDEF0123456789ABCDEF01234567",
    ], ["firefox"], opens_other_ewf_partition=False),
    Case("tor_state", ["Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data/Tor/torrc"], ["tor"],
         opens_other_ewf_partition=False, keeps_a_path_once=True),
    Case("safari_bookmarks", [f"{SAFARI}/Bookmarks.plist"]),
    Case("safari_cache", ["Users/alice/Library/Caches/com.apple.Safari/Cache.db"]),
    Case("safari_cookies", ["Users/alice/Library/Cookies/Cookies.binarycookies"]),
    Case("safari_downloads", [f"{SAFARI}/Downloads.plist"]),
    Case("safari_extensions", [f"{SAFARI}/Extensions/Extensions.plist"]),
    Case("safari_favicons", [f"{SAFARI}/Favicon Cache/favicons.db"]),
    Case("safari_history", [f"{SAFARI}/History.db"]),
    Case("safari_reading_list", [f"{SAFARI}/Bookmarks.plist"]),
    Case("safari_sessions", [f"{SAFARI}/LastSession.plist"]),
    Case("safari_storage", [f"{SAFARI}/LocalStorage/https_example.com_0.localstorage"]),
    Case("safari_top_sites", [f"{SAFARI}/TopSites.plist"]),
    Case("ie_classic_history", [f"{MS_LOCAL}/Windows/History/History.IE5/index.dat"]),
    Case("ie_dom_storage", [f"{MS_LOCAL}/Internet Explorer/DOMStore/ABCDEFGH/example[1].xml"]),
    Case("ie_favorites", ["Users/alice/Favorites/Example.url"]),
    Case("ie_inetcookies", [f"{MS_LOCAL}/Windows/INetCookies/ABCDEFGH.cookie"]),
    Case("ie_tab_recovery", [
        f"{MS_LOCAL}/Internet Explorer/Recovery/Active/{{11111111-2222-3333-4444-555555555555}}.dat",
    ]),
    Case("ie_typed_urls", ["Users/alice/NTUSER.DAT"]),
    Case("ie_webcache", [f"{MS_LOCAL}/Windows/WebCache/WebCacheV01.dat"]),
    Case("edge_legacy_container", [f"{EDGE_LEGACY}/History/container.dat"]),
    Case("edge_reading_list", [f"{EDGE_LEGACY}/User/Default/ReadingList/item1.dat"]),
]

CASE_IDS = [case.name for case in CASES]


def file_content(rel_path: str, label: str) -> bytes:
    """Content of an evidence file; ``label`` makes it differ between filesystems.

    Chromium Extensions parses what it finds, so its two files are valid JSON.
    """
    if rel_path.endswith("/manifest.json"):
        return json.dumps({"name": f"Extension {label}", "version": "1.0", "manifest_version": 3}).encode()
    if rel_path.endswith("/Preferences"):
        return json.dumps({"extensions": {"settings": {}}, "label": label}).encode()
    return f"content of {label}".encode()


class RecordingDirectory(MountedFS):
    """Directory evidence that records every file it is asked to read."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.read_paths: list[str] = []

    def open_for_read(self, path: str):
        self.read_paths.append(path)
        return super().open_for_read(path)

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        self.read_paths.append(path)
        return super().open_for_stream(path, chunk_size)


class RecordingCallbacks:
    """Extractor callbacks that keep the run log."""

    def __init__(self) -> None:
        self.logs: list[tuple[str, str]] = []

    def on_step(self, step_name):  # noqa: ARG002
        pass

    def on_progress(self, current, total, message=""):  # noqa: ARG002
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error, details=""):
        self.logs.append(("error", f"{error} {details}"))

    def is_cancelled(self):
        return False

    def warnings(self) -> list[str]:
        return [message for level, message in self.logs if level == "warning"]


@dataclass
class Run:
    returned: object
    manifest: dict
    callbacks: RecordingCallbacks

    @property
    def copied(self) -> list[dict]:
        """Manifest entries of artifacts that were copied."""
        return [
            entry
            for key in ENTRY_KEYS
            for entry in self.manifest.get(key) or []
            if isinstance(entry, dict) and entry.get("copy_status") != "error"
        ]

    @property
    def failed(self) -> list[dict]:
        return [
            entry
            for key in ENTRY_KEYS
            for entry in self.manifest.get(key) or []
            if isinstance(entry, dict) and entry.get("copy_status") == "error"
        ]

    @property
    def skipped(self) -> list[dict]:
        return self.manifest.get("skipped_files", [])


@pytest.fixture
def evidence_conn(case_context):
    conn = case_context.manager.get_evidence_conn(
        case_context.evidence_id, case_context.evidence_label
    )
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture
def run_extractor(extractor_registry, case_context, evidence_conn, tmp_path):
    """Run one extractor and return its result with the manifest it wrote."""

    def _run(case: Case, evidence_fs) -> Run:
        config = {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "evidence_conn": evidence_conn,
            # Firefox Cache opens its own connection to the evidence database
            "case_root": case_context.case_dir,
            "case_db_path": case_context.case_db_path,
            **case.extra,
        }
        if case.browsers:
            config["browsers"] = case.browsers

        output_dir = tmp_path / "output" / case.name
        callbacks = RecordingCallbacks()
        returned = extractor_registry.get(case.name).run_extraction(
            evidence_fs, output_dir, config, callbacks
        )

        # The run manifest is in the output folder or in its run folder. Deeper
        # files of that name are copied evidence (an extension's manifest.json).
        manifests = sorted(output_dir.glob("manifest.json")) or sorted(output_dir.glob("*/manifest.json"))
        assert len(manifests) == 1, f"{case.name} wrote {len(manifests)} manifests"
        return Run(returned, json.loads(manifests[0].read_text()), callbacks)

    return _run


@pytest.fixture
def directory(tmp_path):
    """Directory evidence."""
    root = tmp_path / "evidence"
    root.mkdir()
    return RecordingDirectory(root)


def write_case_files(root: Path, case: Case, label: str) -> None:
    for rel_path in case.paths:
        write_file(root, rel_path, file_content(rel_path, label))


def list_case_files(conn, evidence_id: int, case: Case, partition_index) -> None:
    for rel_path in case.paths:
        add_to_file_list(conn, evidence_id, rel_path, partition_index)


def md5_values(case: Case, label: str) -> set[str]:
    return {hashlib.md5(file_content(rel_path, label)).hexdigest() for rel_path in case.paths}


def assert_copied_from(run: Run, case: Case, label: str, partition_index: int) -> None:
    """Something was copied, all of it from the filesystem with ``label``, recorded for the partition."""
    assert run.copied, f"{case.name} copied nothing; notes: {run.manifest.get('notes')}"
    assert not run.failed
    # Chromium Extensions records the partition per extension, not per copied file
    recorded = [entry["partition_index"] for entry in run.copied if "partition_index" in entry]
    assert recorded and set(recorded) == {partition_index}
    for entry in run.copied:
        if entry.get("md5"):
            assert entry["md5"] in md5_values(case, label)


def test_all_cases_are_registered(extractor_registry_names):
    assert {case.name for case in CASES} <= set(extractor_registry_names)


@pytest.mark.parametrize("case", CASES, ids=CASE_IDS)
def test_numbered_rows_are_not_read_from_directory_evidence(
    case, case_context, evidence_conn, directory, run_extractor
):
    """The same path listed for partitions 1 and 2: the one file in the directory belongs to neither."""
    write_case_files(directory.root, case, "the directory")
    list_case_files(evidence_conn, case_context.evidence_id, case, 1)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, directory)

    assert run.copied == []
    assert run.failed == []
    assert directory.read_paths == []

    expected_partitions = {1} if case.keeps_a_path_once else {1, 2}
    assert {entry["partition_index"] for entry in run.skipped} == expected_partitions
    assert all(entry["reason"] == NO_EWF_PATHS_REASON for entry in run.skipped)
    # A storage location is recorded as the folder that holds the listed files
    assert all(
        any(path == entry["logical_path"] or path.startswith(entry["logical_path"] + "/") for path in case.paths)
        for entry in run.skipped
    )

    assert run.manifest["status"] == "partial"
    assert run.returned is True
    for partition_index in expected_partitions:
        expected = f"on partition {partition_index}: {NO_EWF_PATHS_REASON}"
        assert any(expected in note for note in run.manifest["notes"])
        assert any(expected in message for message in run.callbacks.warnings())


@pytest.mark.parametrize("listed_partition", [None, -1], ids=["null", "minus_one"])
@pytest.mark.parametrize("case", CASES, ids=CASE_IDS)
def test_rows_without_a_partition_number_are_read_from_directory_evidence(
    case, listed_partition, case_context, evidence_conn, directory, run_extractor
):
    """A CSV import without a partition column stores NULL, which discovery reports as 0."""
    write_case_files(directory.root, case, "the directory")
    list_case_files(evidence_conn, case_context.evidence_id, case, listed_partition)

    run = run_extractor(case, directory)

    assert_copied_from(run, case, "the directory", 0 if listed_partition is None else -1)
    assert run.skipped == []
    assert run.manifest["status"] == "ok"
    assert run.returned is True


@pytest.mark.parametrize("case", CASES, ids=CASE_IDS)
def test_numbered_row_is_skipped_next_to_a_row_without_a_number(
    case, case_context, evidence_conn, directory, run_extractor
):
    write_case_files(directory.root, case, "the directory")
    list_case_files(evidence_conn, case_context.evidence_id, case, 0)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, directory)

    assert_copied_from(run, case, "the directory", 0)
    assert run.returned is True
    if case.keeps_a_path_once:
        # The row of partition 2 is dropped before the partition check
        assert run.skipped == []
        assert run.manifest["status"] == "ok"
    else:
        assert {entry["partition_index"] for entry in run.skipped} == {2}
        assert run.manifest["status"] == "partial"


@pytest.mark.parametrize(
    "case",
    [case for case in CASES if case.opens_other_ewf_partition],
    ids=[case.name for case in CASES if case.opens_other_ewf_partition],
)
def test_other_partition_of_an_ewf_image_is_still_opened(
    case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """Control: with EWF paths, a file listed for partition 2 is read from partition 2."""
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[1], case, "partition 1")
    write_case_files(roots[2], case, "partition 2")
    opened = patch_open_ewf_partition(monkeypatch, roots)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)
    open_partition = PartitionFS(roots[1], 1, EWF_PATHS)

    run = run_extractor(case, open_partition)

    assert 2 in opened
    assert_copied_from(run, case, "partition 2", 2)
    assert open_partition.read_paths == []
    assert run.skipped == []
    assert run.manifest["status"] == "ok"


def test_jump_lists_skip_a_numbered_row_on_directory_evidence(
    case_context, evidence_conn, directory, run_extractor
):
    """Jump Lists match the file list only for this literal file name (its patterns are
    compared as exact names); that is enough to reach the partition check."""
    case = Case("system_jump_lists", [
        "Users/alice/AppData/Roaming/Microsoft/Windows/Recent/AutomaticDestinations/"
        "%.automaticDestinations-ms",
    ])
    write_case_files(directory.root, case, "the directory")
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, directory)

    assert run.copied == []
    assert directory.read_paths == []
    assert [entry["partition_index"] for entry in run.skipped] == [2]
    assert run.manifest["status"] == "partial"


def test_chromium_extensions_note_the_search_of_the_folder_after_a_skip(
    case_context, evidence_conn, directory, run_extractor
):
    """Chromium Extensions takes only the filesystems to search from the file list and
    then searches them as a whole. An extension that the file list gives for a skipped
    partition is found in the folder all the same: it is recorded for the folder, where
    it was read, and a note says so."""
    extensions = f"{CHROME}/Extensions"
    listed_without_number = f"{extensions}/aaaabbbbccccddddeeeeffffgggghhhh/1.0_0/manifest.json"
    listed_for_partition_2 = f"{extensions}/bbbbccccddddeeeeffffgggghhhhiiii/2.0_0/manifest.json"
    case = Case("chromium_extensions", [listed_without_number, listed_for_partition_2], ["chrome"])
    write_case_files(directory.root, case, "the directory")
    add_to_file_list(evidence_conn, case_context.evidence_id, listed_without_number, None)
    add_to_file_list(evidence_conn, case_context.evidence_id, listed_for_partition_2, 2)

    run = run_extractor(case, directory)

    assert [entry["logical_path"] for entry in run.skipped] == [listed_for_partition_2]
    assert run.manifest["status"] == "partial"
    # Both are in the folder, and both are recorded for the folder (0), none for partition 2
    recorded = {ext["extension_id"]: ext["partition_index"] for ext in run.manifest["extensions"]}
    assert recorded == {
        "aaaabbbbccccddddeeeeffffgggghhhh": 0,
        "bbbbccccddddeeeeffffgggghhhhiiii": 0,
    }
    note = "The open filesystem was searched as a whole."
    assert any(entry.startswith(note) for entry in run.manifest["notes"])
    assert any(message.startswith(note) for message in run.callbacks.warnings())


def test_skipped_partition_is_not_listed_as_scanned(
    case_context, evidence_conn, directory, run_extractor
):
    case = next(case for case in CASES if case.name == "firefox_cookies")
    write_case_files(directory.root, case, "the directory")
    list_case_files(evidence_conn, case_context.evidence_id, case, 0)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, directory)

    assert run.manifest["partitions_scanned"] == [0]


def test_rows_of_the_removed_csv_import_are_kept_and_read_as_before(
    case_context, evidence_conn, directory, run_extractor
):
    """The CSV import is gone (#103); the rows it wrote into older cases are not.

    Such rows have ``import_source`` 'ftk', 'encase' or 'generic' and a partition
    number only if the CSV had a partition column. Discovery still returns them,
    an extractor reads the row without a number from the folder and skips the
    numbered one, and the run leaves the rows as they were.
    """
    case = next(case for case in CASES if case.name == "firefox_cookies")
    write_case_files(directory.root, case, "the directory")
    (listed_path,) = case.paths
    add_to_file_list(evidence_conn, case_context.evidence_id, listed_path, None, import_source="ftk")
    add_to_file_list(evidence_conn, case_context.evidence_id, listed_path, 2, import_source="generic")

    def stored_rows():
        return [tuple(row) for row in evidence_conn.execute("SELECT * FROM file_list ORDER BY id")]

    def stored_sources():
        return [
            tuple(row)
            for row in evidence_conn.execute(
                "SELECT import_source, partition_index FROM file_list ORDER BY id"
            )
        ]

    rows_before = stored_rows()
    assert stored_sources() == [("ftk", None), ("generic", 2)]

    found = discover_from_file_list(
        evidence_conn, case_context.evidence_id, filename_patterns=["cookies.sqlite"]
    )

    assert found.error is None
    assert found.total_matches == 2
    # A row without a number is reported as 0
    assert found.partitions_with_matches == [0, 2]
    assert [match.file_path for match in found.get_all_matches()] == [listed_path, listed_path]

    run = run_extractor(case, directory)

    assert_copied_from(run, case, "the directory", 0)
    assert [(entry["logical_path"], entry["partition_index"]) for entry in run.skipped] == [
        (listed_path, 2)
    ]
    assert all(entry["reason"] == NO_EWF_PATHS_REASON for entry in run.skipped)
    assert run.manifest["status"] == "partial"
    assert run.returned is True
    expected = f"on partition 2: {NO_EWF_PATHS_REASON}"
    assert any(expected in message for message in run.callbacks.warnings())

    assert stored_rows() == rows_before
    assert stored_sources() == [("ftk", None), ("generic", 2)]
