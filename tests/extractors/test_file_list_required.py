"""Extractors that use the file list never search a filesystem (issue #91).

The file list is the only source for discovery. Every registered extractor
that uses the file list helpers is run

- without a file list (empty file list, no database connection, directory
  evidence): the run must end with status ``error`` and the request to run
  the File List extractor, the same text for every extractor;
- with a file list that has no match for it: nothing is found.

In both cases the open filesystem must not be searched, although the
artifacts are there, and nothing may announce a search.

The extractors are found by their source (see
``tests/fixtures/file_list_discovery.py``), so a new extractor that uses the
helpers is covered without a change here.
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import (
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    OWN_CONNECTION,
    FileListFailure,
    PartitionFS,
    add_to_file_list,
    file_list_extractor_names,
    logged_texts,
    mock_callbacks,
    write_file,
)

FILE_LIST_EXTRACTORS = list(file_list_extractor_names())

# Extractors that still search the open filesystem, with the issue that
# changes them. Empty since #110 (Jump Lists).
NOT_REQUIRED_YET: dict[str, str] = {}

# Extractors with their own database connection (OWN_CONNECTION) have their
# own tests for a missing file list.
REQUIRING_EXTRACTORS = [
    name for name in FILE_LIST_EXTRACTORS
    if name not in NOT_REQUIRED_YET and name not in OWN_CONNECTION
]

# Texts that announce a search of a filesystem in place of the file list
_SEARCH_ANNOUNCEMENT = re.compile(
    r"fall(ing|s)? ?back|fallback"
    r"|single[- ]partition"
    r"|filesystem (scan|discovery|search)"
    r"|using filesystem"
    r"|(active|open|current|main) partition (discovery|scan|search)"
    r"|scanning (the )?(filesystem|partition)",
    re.IGNORECASE,
)

_CHROME = "Users/A/AppData/Local/Google/Chrome/User Data"
_EDGE = "Users/A/AppData/Local/Microsoft/Edge/User Data"
_FIREFOX = "Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/abcd1234.default-release"
_FIREFOX_LOCAL = "Users/A/AppData/Local/Mozilla/Firefox/Profiles/abcd1234.default-release"
_TOR = "Users/A/Desktop/Tor Browser/Browser/TorBrowser/Data"
_IE = "Users/A/AppData/Local/Microsoft/Windows"
_EDGE_LEGACY = "Users/A/AppData/Local/Packages/Microsoft.MicrosoftEdge_8wekyb3d8bbwe"
_SAFARI = "Users/a/Library"

# Artifacts of every browser family on the open partition. A search of the
# open filesystem would find them.
ARTIFACTS_ON_OPEN_PARTITION = [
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
]


def _empty_file_list(tmp_path, evidence_db, evidence_id):  # noqa: ARG001
    """An E01 image whose file list has no rows (File List did not run)."""
    return PartitionFS(tmp_path / "partition1", 1, EWF_PATHS), FileListFailure(evidence_db)


def _no_connection(tmp_path, evidence_db, evidence_id):  # noqa: ARG001
    """A run without a database connection in its config."""
    return PartitionFS(tmp_path / "partition1", 1, EWF_PATHS), None


def _directory_evidence(tmp_path, evidence_db, evidence_id):  # noqa: ARG001
    """Directory evidence: one filesystem without EWF paths, and no file list."""
    return PartitionFS(tmp_path / "partition1", 0, None), FileListFailure(evidence_db)


WITHOUT_FILE_LIST = {
    "empty-file-list": _empty_file_list,
    "no-connection": _no_connection,
    "directory-evidence": _directory_evidence,
}


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def open_partition(tmp_path):
    """Folder of the open partition, with artifacts of every browser family."""
    root = tmp_path / "partition1"
    root.mkdir()
    for rel_path in ARTIFACTS_ON_OPEN_PARTITION:
        write_file(root, rel_path, b"")
    return root


def _run(name, fs, conn, extractor_registry, case_context, tmp_path):
    output_dir = tmp_path / "output" / name
    output_dir.mkdir(parents=True)
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
    }
    if conn is not None:
        config["evidence_conn"] = conn
    ok = extractor_registry.get(name).run_extraction(fs, output_dir, config, callbacks)
    return ok, output_dir, callbacks


def _assert_filesystem_not_searched(fs) -> None:
    assert fs.scanned_patterns == []
    assert fs.walked_paths == []
    assert fs.read_paths == []


def _assert_no_search_announced(callbacks, manifest) -> None:
    announced = [text for text in logged_texts(callbacks) if _SEARCH_ANNOUNCEMENT.search(text)]
    assert not announced, announced
    notes = [str(note) for note in manifest.get("notes") or []]
    assert not [note for note in notes if _SEARCH_ANNOUNCEMENT.search(note)], notes


def test_exceptions_are_registered_file_list_extractors(extractor_registry_names):
    """The exceptions name extractors that exist and use the file list."""
    assert set(NOT_REQUIRED_YET) <= set(FILE_LIST_EXTRACTORS)
    assert set(OWN_CONNECTION) <= set(FILE_LIST_EXTRACTORS)
    assert set(FILE_LIST_EXTRACTORS) <= set(extractor_registry_names)
    for test_file in OWN_CONNECTION.values():
        assert (Path(__file__).resolve().parents[2] / test_file).exists()


def test_required_message_does_not_announce_a_search():
    """The message itself is not taken for the announcement of a search."""
    assert not _SEARCH_ANNOUNCEMENT.search(FILE_LIST_REQUIRED_MESSAGE)
    assert not _SEARCH_ANNOUNCEMENT.search(FILE_LIST_REQUIRED_TITLE)


@pytest.mark.parametrize("scenario", WITHOUT_FILE_LIST)
@pytest.mark.parametrize("name", REQUIRING_EXTRACTORS)
def test_without_file_list_the_run_ends_with_error(
    name, scenario, extractor_registry, case_context, evidence_db, tmp_path,
    open_partition, collector,
):
    fs, conn = WITHOUT_FILE_LIST[scenario](tmp_path, evidence_db, case_context.evidence_id)

    ok, output_dir, callbacks = _run(name, fs, conn, extractor_registry, case_context, tmp_path)

    assert ok is False

    # One manifest: status error and the request to run File List, once
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    manifest = json.loads(manifests[0].read_text())
    assert manifest["status"] == "error"
    assert manifest["notes"].count(FILE_LIST_REQUIRED_MESSAGE) == 1, manifest["notes"]

    # The run log has the same text, once
    callbacks.on_error.assert_called_once_with(
        FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE
    )

    # Nothing was extracted, and nothing was searched in place of the file list
    assert not manifest.get("files")
    _assert_filesystem_not_searched(fs)
    _assert_no_search_announced(callbacks, manifest)

    # A statistics run that was started is finished with error
    if collector.start_run.called:
        collector.finish_run.assert_called_once()
        finish = collector.finish_run.call_args
        status = finish.kwargs.get("status", finish.args[2] if len(finish.args) > 2 else None)
        assert status == "error"


@pytest.mark.parametrize("name", REQUIRING_EXTRACTORS)
def test_file_list_without_a_match_is_not_replaced_by_a_search(
    name, extractor_registry, case_context, evidence_db, tmp_path, open_partition,
):
    """The file list exists and has no row for the extractor: nothing is found."""
    add_to_file_list(evidence_db, case_context.evidence_id, "/Data/readme.txt", 1, import_source="fls")
    fs = PartitionFS(open_partition, 1, EWF_PATHS)
    conn = FileListFailure(evidence_db)

    ok, output_dir, callbacks = _run(name, fs, conn, extractor_registry, case_context, tmp_path)

    assert conn.file_list_queries, f"{name} did not query the file list"

    # Not an error, and not the request for a file list: there is one
    assert ok is not False
    callbacks.on_error.assert_not_called()
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    manifest = json.loads(manifests[0].read_text())
    assert manifest["status"] != "error"
    assert FILE_LIST_REQUIRED_MESSAGE not in (manifest.get("notes") or [])

    # The artifacts on the open partition are not found by a search
    assert not manifest.get("files")
    _assert_filesystem_not_searched(fs)
    _assert_no_search_announced(callbacks, manifest)
