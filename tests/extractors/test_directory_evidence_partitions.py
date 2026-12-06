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

Issue #146: the file list of a folder is made by the File List extractor
(a walk of the folder). With that list, and nothing written to it by hand,
every extractor above finds and copies its files from the folder.

The tests at the end (issue #90) cover the extractors that read another
partition's files from the open partition of an EWF image: every file is read
from the partition the file list gives for it, and a partition that cannot be
opened is skipped.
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
ENTRY_KEYS = ("files", "xpi_files", "storage_locations", "extensions", "extracted_hives")


@dataclass
class Case:
    """One extractor with the evidence paths its discovery finds."""

    name: str
    paths: List[str]
    browsers: Optional[List[str]] = None
    # On an EWF image the extractor opens the partition the file list gives.
    # False for Firefox Cache without icat (#92).
    opens_other_ewf_partition: bool = True
    extra: dict = field(default_factory=dict)


CASES = [
    Case("chromium_autofill", [f"{CHROME}/Web Data"], ["chrome"]),
    Case("chromium_bookmarks", [f"{CHROME}/Bookmarks"], ["chrome"]),
    Case("chromium_browser_storage", [
        f"{CHROME}/Local Storage/leveldb/000003.log",
        f"{CHROME}/Local Storage/leveldb/CURRENT",
    ], ["chrome"]),
    Case("chromium_config", [f"{CHROME}/Preferences"], ["chrome"]),
    # Chromium Cache (#101): it stopped with "'MountedFS' object is not
    # subscriptable" on directory evidence as soon as it found a cache folder
    Case("cache_simple", [
        f"{CHROME}/Cache/Cache_Data/index",
        f"{CHROME}/Cache/Cache_Data/f_000001",
    ], ["chrome"]),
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
    Case("firefox_browser_storage", [f"{FIREFOX}/webappsstore.sqlite"], ["firefox"]),
    Case("firefox_config", [f"{FIREFOX}/prefs.js"], ["firefox"]),
    Case("firefox_cookies", [f"{FIREFOX}/cookies.sqlite"], ["firefox"]),
    Case("firefox_downloads", [f"{FIREFOX}/places.sqlite"], ["firefox"]),
    Case("firefox_extensions", [f"{FIREFOX}/extensions.json"], ["firefox"]),
    Case("firefox_favicons", [f"{FIREFOX}/favicons.sqlite"], ["firefox"]),
    Case("firefox_history", [f"{FIREFOX}/places.sqlite"], ["firefox"]),
    Case("firefox_permissions", [f"{FIREFOX}/permissions.sqlite"], ["firefox"]),
    Case("firefox_sessions", [f"{FIREFOX}/sessionstore.jsonlz4"], ["firefox"]),
    Case("firefox_sync_data", [f"{FIREFOX}/signedInUser.json"], ["firefox"]),
    Case("cache_firefox", [
        f"{FIREFOX_LOCAL}/cache2/entries/0123456789ABCDEF0123456789ABCDEF01234567",
    ], ["firefox"], opens_other_ewf_partition=False),
    Case("tor_state", ["Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data/Tor/torrc"], ["tor"]),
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
    # Registry Reader, DPAPI Decrypt and macOS Plist Reader (#93)
    Case("system_registry", [
        "Windows/System32/config/SOFTWARE",
        "Users/alice/NTUSER.DAT",
    ]),
    Case("system_dpapi_decrypt", [
        "Windows/System32/config/SYSTEM",
        "Users/alice/AppData/Roaming/Microsoft/Protect/S-1-5-21-1111111111-2222222222-3333333333-1001/"
        "01234567-89ab-cdef-0123-456789abcdef",
        "Users/alice/AppData/Local/Google/Chrome/User Data/Local State",
    ]),
    Case("system_macos_plist", [
        "System/Library/CoreServices/SystemVersion.plist",
        "Users/alice/Library/Preferences/com.apple.finder.plist",
    ]),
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
    output_dir: Optional[Path] = None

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
        return Run(returned, json.loads(manifests[0].read_text()), callbacks, output_dir)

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

    expected_partitions = {1, 2}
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


JUMP_LISTS = Case("system_jump_lists", [
    # Jump Lists match the file list only for this literal file name (its
    # patterns are compared as exact names)
    "Users/alice/AppData/Roaming/Microsoft/Windows/Recent/AutomaticDestinations/"
    "%.automaticDestinations-ms",
])


def folder_snapshot(root: Path) -> dict:
    return {
        path.relative_to(root).as_posix(): (path.is_dir(), path.stat().st_size, path.stat().st_mtime_ns)
        for path in root.rglob("*")
    }


@pytest.fixture
def walk_folder(extractor_registry, case_context, evidence_conn, tmp_path):
    """Generate the file list of directory evidence with the File List extractor (#146)."""

    def _walk(evidence_fs) -> dict:
        output_dir = tmp_path / "output" / "file_list"
        callbacks = RecordingCallbacks()
        returned = extractor_registry.get("file_list").run_extraction(
            evidence_fs,
            output_dir,
            {
                "evidence_id": case_context.evidence_id,
                "evidence_label": case_context.evidence_label,
                "evidence_conn": evidence_conn,
            },
            callbacks,
        )
        assert returned is True, callbacks.logs
        return json.loads((output_dir / "manifest.json").read_text())

    return _walk


@pytest.mark.parametrize("case", CASES + [JUMP_LISTS], ids=CASE_IDS + [JUMP_LISTS.name])
def test_extractors_read_the_file_list_made_by_the_folder_walk(
    case, case_context, evidence_conn, directory, walk_folder, run_extractor
):
    """Issue #146: File List walks the folder, then the extractor runs as on an image."""
    write_case_files(directory.root, case, "the directory")
    write_file(directory.root, "Users/alice/Documents/unrelated.txt", b"not an artifact")
    before = folder_snapshot(directory.root)

    manifest = walk_folder(directory)

    assert manifest["status"] == "ok"
    assert manifest["source"] == "folder_walk"
    assert manifest["entries"] == len(case.paths) + 1
    # The walk reads directory entries only
    assert directory.read_paths == []
    listed = {
        (row[0], row[1]) for row in evidence_conn.execute(
            "SELECT file_path, partition_index FROM file_list WHERE evidence_id = ?",
            (case_context.evidence_id,),
        )
    }
    assert listed == {(f"/{path}", -1) for path in case.paths + ["Users/alice/Documents/unrelated.txt"]}

    run = run_extractor(case, directory)

    assert_copied_from(run, case, "the directory", -1)
    assert run.skipped == []
    assert run.manifest["status"] == "ok"
    assert run.returned is True
    assert "Users/alice/Documents/unrelated.txt" not in {path.lstrip("/") for path in directory.read_paths}
    assert folder_snapshot(directory.root) == before


def test_one_folder_walk_serves_every_extractor(
    case_context, evidence_conn, directory, walk_folder, run_extractor
):
    """One folder with the files of all extractors, one File List run, then each extractor."""
    cases = CASES + [JUMP_LISTS]
    for case in cases:
        write_case_files(directory.root, case, "the directory")
    paths = {path for case in cases for path in case.paths}

    manifest = walk_folder(directory)

    assert manifest["entries"] == len(paths)
    not_ok = []
    for case in cases:
        run = run_extractor(case, directory)
        if not run.copied or run.failed or run.skipped or run.returned is not True:
            not_ok.append(case.name)
    assert not_ok == []


# The file list of a folder gives every path with a leading "/", and so do
# the paths that are taken from it and searched below: the embedded Chromium
# root, the folder of a WebCache database. The search of the folder did not
# match a pattern with a leading "/", so these three found nothing.

EMBEDDED_APP = "ProgramData/SomeApp/User Data"
EMBEDDED_APP_FILES = [
    # Two signals make the folder an embedded Chromium root
    f"{EMBEDDED_APP}/Default/Network/Cookies",
    f"{EMBEDDED_APP}/Default/History",
]
EMBEDDED_CACHE_FILES = [
    f"{EMBEDDED_APP}/Default/Cache/Cache_Data/index",
    f"{EMBEDDED_APP}/Default/Cache/Cache_Data/f_000002",
]
EMBEDDED_EXTENSION_FILES = [
    f"{EMBEDDED_APP}/Default/Preferences",
    f"{EMBEDDED_APP}/Default/Extensions/ppppoooonnnnmmmmllllkkkkjjjjiiii/2.0_0/manifest.json",
]


def test_chromium_cache_below_an_embedded_root_of_a_walked_folder(
    case_context, evidence_conn, directory, walk_folder, run_extractor
):
    case = Case("cache_simple", EMBEDDED_APP_FILES + EMBEDDED_CACHE_FILES, ["chrome"])
    write_case_files(directory.root, case, "the directory")
    walk_folder(directory)

    run = run_extractor(case, directory)

    assert sorted(entry["logical_path"].lstrip("/") for entry in run.copied) == sorted(EMBEDDED_CACHE_FILES)
    assert {entry["browser"] for entry in run.copied} == {"chromium_embedded"}
    assert_copied_from(run, case, "the directory", -1)
    assert run.skipped == []
    assert run.manifest["status"] == "ok"


def test_chromium_extensions_below_an_embedded_root_of_a_walked_folder(
    case_context, evidence_conn, directory, walk_folder, run_extractor
):
    case = Case("chromium_extensions", EMBEDDED_APP_FILES + EMBEDDED_EXTENSION_FILES, ["chrome"])
    write_case_files(directory.root, case, "the directory")
    # A manifest.json further down in the extension is not an extension
    nested = f"{Path(EMBEDDED_EXTENSION_FILES[1]).parent}/node_modules/part/manifest.json"
    write_file(directory.root, nested, file_content(nested, "a nested folder"))
    walk_folder(directory)

    run = run_extractor(case, directory)

    extensions = run.manifest["extensions"]
    assert [(e["extension_id"], e["browser"], e["name"]) for e in extensions] == [
        ("ppppoooonnnnmmmmllllkkkkjjjjiiii", "chromium_embedded", "Extension the directory"),
    ]
    assert [e["source_path"].lstrip("/") for e in run.manifest["preferences_files"]] == [
        EMBEDDED_EXTENSION_FILES[0],
    ]
    assert run.manifest["status"] == "ok"


def test_webcache_logs_of_a_walked_folder(
    case_context, evidence_conn, directory, walk_folder, run_extractor
):
    folder = f"{MS_LOCAL}/Windows/WebCache"
    names = ["WebCacheV01.dat", "V01.log", "V01.chk", "V0100001.log", "V0100002.log", "V01res00001.jrs"]
    case = Case("ie_webcache", [f"{folder}/{name}" for name in names])
    write_case_files(directory.root, case, "the directory")
    # Files with such names in a folder below are not logs of this database
    write_file(directory.root, f"{folder}/V01old/V0100009.log", b"not a log of the database")
    write_file(directory.root, f"{folder}/V01res/V01res00009.jrs", b"not a journal of the database")
    walk_folder(directory)

    run = run_extractor(case, directory)

    assert sorted(entry["logical_path"].lstrip("/") for entry in run.copied) == sorted(case.paths)
    assert run.failed == []
    assert run.manifest["status"] == "ok"


def test_webcache_database_at_the_top_of_a_walked_folder(
    case_context, evidence_conn, directory, walk_folder, run_extractor
):
    """A WebCache folder added by itself: the folder of the database is ``/``."""
    names = ["WebCacheV01.dat", "V01.log", "V0100001.log", "V01res00001.jrs"]
    case = Case("ie_webcache", names)
    write_case_files(directory.root, case, "the directory")
    write_file(directory.root, "V01old/V0100009.log", b"not a log of the database")
    write_file(directory.root, "V01res/V01res00009.jrs", b"not a journal of the database")
    walk_folder(directory)

    run = run_extractor(case, directory)

    assert sorted(entry["logical_path"].lstrip("/") for entry in run.copied) == sorted(names)
    assert run.failed == []
    assert run.manifest["status"] == "ok"


def test_chromium_extensions_take_no_manifest_from_inside_an_extension(
    case_context, evidence_conn, directory, walk_folder, run_extractor
):
    """The patterns end in ``Extensions/*/*/manifest.json``: id, version, file."""
    case = next(case for case in CASES if case.name == "chromium_extensions")
    write_case_files(directory.root, case, "the directory")
    nested = f"{CHROME}/Extensions/aaaabbbbccccddddeeeeffffgggghhhh/1.0_0/node_modules/part/manifest.json"
    write_file(directory.root, nested, file_content(nested, "a nested folder"))
    walk_folder(directory)

    run = run_extractor(case, directory)

    assert [(e["extension_id"], e["name"]) for e in run.manifest["extensions"]] == [
        ("aaaabbbbccccddddeeeeffffgggghhhh", "Extension the directory"),
    ]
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


def test_chromium_cache_records_minus_1_in_manifest_and_extracted_files(
    case_context, evidence_conn, directory, run_extractor
):
    """Rows listed with -1 keep -1 (#79); Chromium Cache recorded the folder's 0 (#101)."""
    case = next(case for case in CASES if case.name == "cache_simple")
    write_case_files(directory.root, case, "the directory")
    list_case_files(evidence_conn, case_context.evidence_id, case, -1)

    run = run_extractor(case, directory)

    assert_copied_from(run, case, "the directory", -1)
    recorded = evidence_conn.execute(
        "SELECT source_path, partition_index FROM extracted_files "
        "WHERE extractor_name = 'cache_simple' AND run_id = ? ORDER BY source_path",
        (run.manifest["run_id"],),
    ).fetchall()
    assert [(path.lstrip("/"), partition) for path, partition in recorded] == [
        (path, -1) for path in sorted(case.paths)
    ]


def test_chromium_cache_copies_a_folder_listed_with_0_and_minus_1_once(
    case_context, evidence_conn, directory, run_extractor
):
    """Chromium Cache searches the evidence folder once for all rows without a
    number (#101). When the file list gives both 0 and -1, the cache is copied
    once and recorded for the folder (0), not once for each number."""
    case = next(case for case in CASES if case.name == "cache_simple")
    write_case_files(directory.root, case, "the directory")
    # NULL counts as -1 in the unique index of the file list, so 0 stands for it
    list_case_files(evidence_conn, case_context.evidence_id, case, 0)
    list_case_files(evidence_conn, case_context.evidence_id, case, -1)

    run = run_extractor(case, directory)

    assert_copied_from(run, case, "the directory", 0)
    assert sorted(entry["logical_path"] for entry in run.copied) == sorted(case.paths)
    assert run.skipped == []
    assert run.manifest["status"] == "ok"


def test_chromium_cache_searches_embedded_roots_listed_with_minus_1(
    case_context, evidence_conn, directory, run_extractor
):
    """The search of the evidence folder takes every embedded root of the folder:
    a root listed with -1 next to a Chrome cache listed without a number (0) is
    searched too (#101). Before, only roots with the number of the folder (0)
    were searched."""
    embedded = "ProgramData/SomeApp/User Data/Default"
    chrome_case = next(case for case in CASES if case.name == "cache_simple")
    embedded_paths = [
        # Two signals make it an embedded Chromium root
        f"{embedded}/Network/Cookies",
        f"{embedded}/History",
        f"{embedded}/Local Storage/leveldb/000003.log",
        f"{embedded}/Cache/Cache_Data/index",
        f"{embedded}/Cache/Cache_Data/f_000002",
    ]
    case = Case("cache_simple", chrome_case.paths + embedded_paths, ["chrome"])
    write_case_files(directory.root, case, "the directory")
    list_case_files(evidence_conn, case_context.evidence_id, chrome_case, None)
    for path in embedded_paths:
        add_to_file_list(evidence_conn, case_context.evidence_id, path, -1)

    run = run_extractor(case, directory)

    copied = {entry["logical_path"] for entry in run.copied}
    # Only the cache files: the other files of the embedded root were copied
    # as cache files too (#129)
    assert copied == set(chrome_case.paths) | {
        f"{embedded}/Cache/Cache_Data/index", f"{embedded}/Cache/Cache_Data/f_000002",
    }
    # The file list gives both 0 and -1 for the folder: recorded as the folder's 0
    assert {entry["partition_index"] for entry in run.copied} == {0}
    assert run.skipped == []
    assert run.manifest["status"] == "ok"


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


# ---------------------------------------------------------------------------
# Other partitions of an EWF image (#90)
# ---------------------------------------------------------------------------

# Extractors that read another partition's files from the open partition
# before #90. The control above runs them too; these tests add the cases of
# the issue.
OTHER_PARTITION_CASES = [
    case for case in CASES
    if case.name in {
        "tor_state",
        "firefox_browser_storage",
        "firefox_permissions",
        "firefox_sessions",
        "chromium_browser_storage",
    }
]
OTHER_PARTITION_IDS = [case.name for case in OTHER_PARTITION_CASES]


def copied_md5s(run: Run, entry: dict) -> set[str]:
    """MD5 values of what a manifest entry copied.

    A storage folder (Chromium Browser Storage) has no hash in the manifest;
    the files copied into its output folder are hashed instead.
    """
    if entry.get("md5"):
        return {entry["md5"]}
    folder = run.output_dir / entry["extracted_path"]
    assert folder.is_dir(), f"no hash and no copied folder for {entry}"
    return {
        hashlib.md5(path.read_bytes()).hexdigest()
        for path in folder.rglob("*")
        if path.is_file()
    }


def assert_read_from(run: Run, case: Case, label: str, partition_index: int) -> None:
    """Every entry recorded for ``partition_index`` holds that partition's content."""
    entries = [entry for entry in run.copied if entry["partition_index"] == partition_index]
    assert entries, f"{case.name} copied nothing for partition {partition_index}"
    for entry in entries:
        md5s = copied_md5s(run, entry)
        assert md5s, f"{case.name} copied no file for {entry}"
        assert md5s <= md5_values(case, label)


class BrokenPartitionFS(PartitionFS):
    """A partition that opens, but none of its files can be read."""

    def read_file(self, path: str) -> bytes:
        raise OSError(f"read error at {path}")

    def open_for_read(self, path: str):
        raise OSError(f"read error at {path}")

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        raise OSError(f"read error at {path}")

    def walk_directory(self, dir_path: str):
        raise OSError(f"read error at {dir_path}")


@pytest.mark.parametrize(
    "same_path_on_open_partition", [False, True], ids=["only_on_2", "also_on_1"]
)
@pytest.mark.parametrize("case", OTHER_PARTITION_CASES, ids=OTHER_PARTITION_IDS)
def test_file_listed_only_for_another_partition_is_read_from_it(
    case, same_path_on_open_partition, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """All matches on one other partition: that partition is opened and read.

    With the same path also on the open partition (different content, not in
    the file list), the copy still has partition 2's hash.
    """
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[2], case, "partition 2")
    if same_path_on_open_partition:
        write_case_files(roots[1], case, "partition 1")
    opened = patch_open_ewf_partition(monkeypatch, roots)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)
    open_partition = PartitionFS(roots[1], 1, EWF_PATHS)

    run = run_extractor(case, open_partition)

    assert list(opened) == [2]
    assert opened[2].closed is True
    assert open_partition.read_paths == []
    assert open_partition.walked_paths == []
    assert_read_from(run, case, "partition 2", 2)
    assert not run.failed
    assert run.skipped == []
    assert run.manifest["status"] == "ok"
    assert run.returned is True


@pytest.mark.parametrize("case", OTHER_PARTITION_CASES, ids=OTHER_PARTITION_IDS)
def test_same_path_on_two_partitions_is_read_from_each(
    case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """The same path with different content on both partitions, listed for both:
    each copy has the hash of the partition it is recorded for."""
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[1], case, "partition 1")
    write_case_files(roots[2], case, "partition 2")
    opened = patch_open_ewf_partition(monkeypatch, roots)
    list_case_files(evidence_conn, case_context.evidence_id, case, 1)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)
    open_partition = PartitionFS(roots[1], 1, EWF_PATHS)

    run = run_extractor(case, open_partition)

    # Partition 1 is the open one: only partition 2 is opened
    assert list(opened) == [2]
    assert {entry["partition_index"] for entry in run.copied} == {1, 2}
    assert_read_from(run, case, "partition 1", 1)
    assert_read_from(run, case, "partition 2", 2)
    assert not run.failed
    assert run.skipped == []
    assert run.manifest["status"] == "ok"


@pytest.mark.parametrize("case", OTHER_PARTITION_CASES, ids=OTHER_PARTITION_IDS)
def test_files_on_the_open_partition_are_read_as_before(
    case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[1], case, "partition 1")
    write_case_files(roots[2], case, "partition 2")
    opened = patch_open_ewf_partition(monkeypatch, roots)
    list_case_files(evidence_conn, case_context.evidence_id, case, 1)
    open_partition = PartitionFS(roots[1], 1, EWF_PATHS)

    run = run_extractor(case, open_partition)

    assert opened == {}
    assert_copied_from(run, case, "partition 1", 1)
    assert run.skipped == []
    assert run.manifest["status"] == "ok"


@pytest.mark.parametrize("case", OTHER_PARTITION_CASES, ids=OTHER_PARTITION_IDS)
def test_partition_that_cannot_be_opened_is_skipped(
    case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """Nothing is read from the open partition in its place."""
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[1], case, "partition 1")

    def failing_open(ewf_paths, partition_index=-1):
        raise RuntimeError("cannot read the volume")

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", failing_open)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)
    open_partition = PartitionFS(roots[1], 1, EWF_PATHS)

    run = run_extractor(case, open_partition)

    reason = "the partition could not be opened (RuntimeError: cannot read the volume)"
    assert run.copied == []
    assert run.failed == []
    assert open_partition.read_paths == []
    assert open_partition.walked_paths == []
    assert run.skipped
    assert {entry["partition_index"] for entry in run.skipped} == {2}
    assert all(entry["reason"] == reason for entry in run.skipped)
    expected = f"on partition 2: {reason}"
    assert any(expected in note for note in run.manifest["notes"])
    assert any(expected in message for message in run.callbacks.warnings())
    assert 2 not in run.manifest.get("partitions_scanned", [])
    assert run.manifest["status"] == "partial"
    assert run.returned is True


@pytest.mark.parametrize("case", OTHER_PARTITION_CASES, ids=OTHER_PARTITION_IDS)
def test_file_that_cannot_be_copied_makes_the_run_partial(
    case, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """A run with files that were not copied does not end with ``ok`` and no note."""
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[2], case, "partition 2")
    patch_open_ewf_partition(monkeypatch, roots, fs_class=BrokenPartitionFS)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)
    open_partition = PartitionFS(roots[1], 1, EWF_PATHS)

    run = run_extractor(case, open_partition)

    assert run.copied == []
    assert run.failed
    assert all(entry["partition_index"] == 2 for entry in run.failed)
    assert open_partition.read_paths == []
    assert any("(partition 2)" in note and "read error" in note for note in run.manifest["notes"])
    assert run.manifest["status"] == "partial"
    assert run.returned is True


class PartitionWithoutFolderListing(PartitionFS):
    """A partition on which a folder cannot be listed (walk_directory finds nothing)."""

    def walk_directory(self, dir_path: str):
        self.walked_paths.append(dir_path)
        return iter(())


class PartitionWithOneUnreadableFile(PartitionFS):
    """A partition on which the file named CURRENT cannot be read."""

    def open_for_stream(self, path: str, chunk_size: int = 65536):
        if path.endswith("/CURRENT"):
            raise OSError("read error at CURRENT")
        return super().open_for_stream(path, chunk_size)


CHROMIUM_STORAGE = next(case for case in CASES if case.name == "chromium_browser_storage")


@pytest.mark.parametrize(
    "fs_class, expected",
    [
        (PartitionWithoutFolderListing, "no file was copied from the folder"),
        (PartitionWithOneUnreadableFile, "1 of 2 files in the folder could not be copied"),
    ],
    ids=["nothing_copied", "one_file_failed"],
)
def test_chromium_storage_folder_not_fully_copied_makes_the_run_partial(
    fs_class, expected, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """A storage folder is a location the file list has files in; copying none
    or only some of them is not ``ok`` without a note (#90)."""
    case = CHROMIUM_STORAGE
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[2], case, "partition 2")
    patch_open_ewf_partition(monkeypatch, roots, fs_class=fs_class)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, PartitionFS(roots[1], 1, EWF_PATHS))

    (entry,) = run.manifest["storage_locations"]
    assert entry["partition_index"] == 2
    assert any(
        note.endswith(f"(partition 2): {expected}") for note in run.manifest["notes"]
    ), run.manifest["notes"]
    assert any(expected in message for message in run.callbacks.warnings())
    assert run.manifest["status"] == "partial"
    assert run.returned is True


def test_chromium_storage_ingestion_skips_a_location_that_was_not_copied(
    extractor_registry, case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """A failed location has no folder; the output folder is not parsed in its place."""
    case = CHROMIUM_STORAGE
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[2], case, "partition 2")
    patch_open_ewf_partition(monkeypatch, roots, fs_class=BrokenPartitionFS)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, PartitionFS(roots[1], 1, EWF_PATHS))
    assert run.failed

    parsed = []
    module = "extractors.browser.chromium.storage.extractor"
    monkeypatch.setattr(f"{module}.parse_leveldb_storage", lambda path, *a, **k: parsed.append(path) or [])
    monkeypatch.setattr(f"{module}.parse_indexeddb_storage", lambda path, *a, **k: parsed.append(path) or [])

    extractor_registry.get(case.name).run_ingestion(
        run.output_dir, evidence_conn, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, RecordingCallbacks(),
    )

    assert parsed == []


def test_chromium_storage_cancelled_inside_the_last_folder_is_cancelled(
    case_context, evidence_conn, tmp_path, monkeypatch, run_extractor
):
    """A folder copy stopped by a cancel is incomplete; the run must not end ``ok``."""
    case = CHROMIUM_STORAGE
    state = {"cancel": False}

    class CancelAfterFirstFile(PartitionFS):
        def open_for_stream(self, path: str, chunk_size: int = 65536):
            state["cancel"] = True
            return super().open_for_stream(path, chunk_size)

    monkeypatch.setattr(RecordingCallbacks, "is_cancelled", lambda self: state["cancel"])
    roots = make_partition_roots(tmp_path)
    write_case_files(roots[2], case, "partition 2")
    patch_open_ewf_partition(monkeypatch, roots, fs_class=CancelAfterFirstFile)
    list_case_files(evidence_conn, case_context.evidence_id, case, 2)

    run = run_extractor(case, PartitionFS(roots[1], 1, EWF_PATHS))

    (entry,) = run.manifest["storage_locations"]
    assert entry["copy_status"] == "cancelled"
    assert entry["file_count"] == 1
    assert run.manifest["status"] == "cancelled"
