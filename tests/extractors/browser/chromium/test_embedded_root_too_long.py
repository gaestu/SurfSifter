"""An embedded Chromium root left out of the file list search is reported (issue #109).

``discover_artifacts_with_embedded_roots()`` leaves out an embedded root whose
path is too long for a file list query and names it in the result's notes.
Every Chromium extractor that would miss the files below such a root must
name it in the run log and in ``manifest.json`` and end with ``partial``.

Two extractors search every embedded root of an opened partition on the
partition itself, so a root left out of the file list search is not missed:

- Chromium Cache opens the partition of every embedded root;
- Chromium Extensions opens a partition when the file list gives another
  extension or Preferences file on it.

The extractors are found by their source, so a new extractor that uses the
helper is covered without a change here.
"""
from __future__ import annotations

import inspect
import json
from functools import lru_cache
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors._shared.file_list_discovery import record_discovery_notes
from extractors.browser.chromium._embedded_discovery import (
    EmbeddedRoot,
    discover_artifacts_with_embedded_roots,
    skipped_root_note,
)
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    logged_texts,
    mock_callbacks,
    write_file,
)

# Escaped for LIKE, each "_" becomes "\_": the patterns of this root are
# longer than MAX_EMBEDDED_PATTERN_BYTES (40,000), the root path itself is not
LONG_ROOT = "/ProgramData/" + "_" * 25_000 + "/User Data"
SHORT_ROOT = "/ProgramData/App/User Data"

# Files of every Chromium artifact, below an embedded root
ROOT_FILES = [
    "Default/History",
    "Default/Cookies",
    "Default/Network/Cookies",
    "Default/Sessions/Session_1",
    "Default/Preferences",
    "Default/Web Data",
    "Default/Login Data",
    "Default/Favicons",
    "Default/Top Sites",
    "Default/Bookmarks",
    "Default/Media History",
    "Default/Network/TransportSecurity",
    "Default/Local Storage/leveldb/CURRENT",
    "Default/Extensions/abcdefghijklmnopabcdefghijklmnop/1.0/manifest.json",
    "Default/Cache/Cache_Data/index",
    "debug.log",
]

NOTE_TEXT = "not searched through the file list"

# Extractors whose package uses the helper; the source scan must find at
# least these
KNOWN_EMBEDDED_ROOT_EXTRACTORS = {
    "chromium_autofill", "chromium_bookmarks", "cache_simple", "chromium_config",
    "chromium_cookies", "chromium_downloads", "chromium_extensions",
    "chromium_favicons", "chromium_history", "media_history", "chromium_permissions",
    "chromium_sessions", "chromium_site_engagement", "chromium_browser_storage",
    "chromium_sync_data", "chromium_transport_security",
}

# Searches every embedded root on the partition of the root (see above)
SEARCHES_ROOT_ON_PARTITION = {"cache_simple"}

# Builds its own patterns from the roots (#109)
EMBEDDED_ARTIFACTS = "chromium_embedded_artifacts"


@lru_cache(maxsize=1)
def _embedded_root_extractor_names() -> tuple[str, ...]:
    """Names of the registered extractors whose package uses the helper."""
    from extractors.extractor_registry import ExtractorRegistry

    names = []
    for extractor in ExtractorRegistry().get_all():
        package_dir = Path(inspect.getfile(type(extractor))).parent
        if any(
            "discover_artifacts_with_embedded_roots" in path.read_text(encoding="utf-8")
            for path in package_dir.rglob("*.py")
        ):
            names.append(extractor.metadata.name)
    return tuple(sorted(names))


EXTRACTORS = sorted(set(_embedded_root_extractor_names()) | {EMBEDDED_ARTIFACTS})


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def _add_root(conn, evidence_id: int, root: str, partition_index: int = 1) -> None:
    for rel_path in ROOT_FILES:
        add_to_file_list(conn, evidence_id, f"{root}/{rel_path}", partition_index)


def _run(extractor_registry, name, case_context, conn, tmp_path):
    root = tmp_path / "partition1"
    root.mkdir(exist_ok=True)
    fs = PartitionFS(root, 1, EWF_PATHS)
    output_dir = tmp_path / "output" / name
    output_dir.mkdir(parents=True)
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
    }
    ok = extractor_registry.get(name).run_extraction(fs, output_dir, config, callbacks)
    # Extensions copies the manifest.json of each extension into its folder
    manifests = [output_dir / "manifest.json"]
    if not manifests[0].exists():
        manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    return ok, json.loads(manifests[0].read_text()), callbacks, fs


def _root_notes(texts):
    return [text for text in texts if NOTE_TEXT in text]


def _warnings(callbacks):
    return [
        str(call.args[0]) for call in callbacks.on_log.call_args_list
        if len(call.args) > 1 and call.args[1] == "warning"
    ]


def test_known_extractors_are_covered(extractor_registry_names):
    """The source scan finds every extractor known to use the helper."""
    assert KNOWN_EMBEDDED_ROOT_EXTRACTORS <= set(extractor_registry_names)
    assert KNOWN_EMBEDDED_ROOT_EXTRACTORS <= set(_embedded_root_extractor_names())
    assert EMBEDDED_ARTIFACTS in extractor_registry_names


@pytest.mark.parametrize("name", EXTRACTORS)
def test_root_left_out_of_the_search_is_reported(
    name, extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    _add_root(evidence_db, case_context.evidence_id, LONG_ROOT)

    ok, manifest, callbacks, _ = _run(extractor_registry, name, case_context, evidence_db, tmp_path)

    # A root too long for a query does not end the run with an error
    assert ok is True, manifest["notes"]
    assert manifest["status"] != "error", manifest["notes"]
    callbacks.on_error.assert_not_called()

    notes = _root_notes(manifest["notes"])
    if name in SEARCHES_ROOT_ON_PARTITION:
        # The root is searched on its partition: nothing is missed
        assert notes == []
        assert _root_notes(logged_texts(callbacks)) == []
        return

    # Named once in the manifest and in the run log, even when the extractor
    # searches for several artifacts
    assert len(notes) == 1, manifest["notes"]
    assert "partition 1" in notes[0]
    assert "too long" in notes[0]
    assert len(_root_notes(_warnings(callbacks))) == 1
    # The note does not copy the whole path
    assert len(notes[0]) < 300
    # Not turned back into ok or skipped by "nothing found"
    assert manifest["status"] == "partial"


@pytest.mark.parametrize("name", EXTRACTORS)
def test_run_without_such_a_root_has_no_note(
    name, extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    _add_root(evidence_db, case_context.evidence_id, SHORT_ROOT)

    _, manifest, callbacks, _ = _run(extractor_registry, name, case_context, evidence_db, tmp_path)

    assert _root_notes(manifest["notes"]) == []
    assert _root_notes(logged_texts(callbacks)) == []


@pytest.mark.parametrize("name", EXTRACTORS)
def test_run_without_embedded_roots_keeps_its_status(
    name, extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    """No embedded root and no artifact: the status is that of a run before #109."""
    add_to_file_list(evidence_db, case_context.evidence_id, "/Data/readme.txt", 1)

    ok, manifest, callbacks, _ = _run(extractor_registry, name, case_context, evidence_db, tmp_path)

    assert ok is True
    assert manifest["status"] in ("ok", "skipped")
    assert _root_notes(manifest["notes"]) == []
    assert _warnings(callbacks) == []


# --- Cache and Extensions search the root on its partition ---------------------


def test_cache_searches_the_root_on_its_partition(
    extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    _add_root(evidence_db, case_context.evidence_id, LONG_ROOT)

    _, manifest, _, fs = _run(extractor_registry, "cache_simple", case_context, evidence_db, tmp_path)

    assert _root_notes(manifest["notes"]) == []
    assert any(LONG_ROOT.strip("/") in pattern for pattern in fs.scanned_patterns)


def test_extensions_searches_the_root_when_its_partition_is_opened(
    extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    """Another extension on the root's partition: the partition is opened and the root searched there."""
    _add_root(evidence_db, case_context.evidence_id, LONG_ROOT)
    chrome_manifest = (
        "/Users/a/AppData/Local/Google/Chrome/User Data/Default/Extensions/"
        "bcdefghijklmnopabcdefghijklmnopa/1.0/manifest.json"
    )
    add_to_file_list(evidence_db, case_context.evidence_id, chrome_manifest, 1)
    write_file(
        tmp_path / "partition1", chrome_manifest.lstrip("/"),
        json.dumps({"name": "Test", "version": "1.0", "manifest_version": 3}).encode(),
    )

    _, manifest, _, fs = _run(
        extractor_registry, "chromium_extensions", case_context, evidence_db, tmp_path,
    )

    assert _root_notes(manifest["notes"]) == []
    assert any(LONG_ROOT.strip("/") in pattern for pattern in fs.scanned_patterns)


def test_extensions_reports_a_root_on_another_partition(
    extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    """A partition is opened, but not the root's: the root is missed."""
    _add_root(evidence_db, case_context.evidence_id, LONG_ROOT, partition_index=2)
    chrome_manifest = (
        "/Users/a/AppData/Local/Google/Chrome/User Data/Default/Extensions/"
        "bcdefghijklmnopabcdefghijklmnopa/1.0/manifest.json"
    )
    add_to_file_list(evidence_db, case_context.evidence_id, chrome_manifest, 1)
    write_file(
        tmp_path / "partition1", chrome_manifest.lstrip("/"),
        json.dumps({"name": "Test", "version": "1.0", "manifest_version": 3}).encode(),
    )

    _, manifest, _, _ = _run(
        extractor_registry, "chromium_extensions", case_context, evidence_db, tmp_path,
    )

    notes = _root_notes(manifest["notes"])
    assert len(notes) == 1
    assert "partition 2" in notes[0]
    assert manifest["status"] == "partial"


# --- Chromium Embedded Artifacts ------------------------------------------------


def _add_embedded_root(conn, evidence_id: int, root: str) -> None:
    """The two signals that make a folder an embedded root."""
    add_to_file_list(conn, evidence_id, f"{root}/Default/History", 1)
    add_to_file_list(conn, evidence_id, f"{root}/Default/Cookies", 1)


def _add_debug_log(conn, evidence_id: int, tmp_path: Path, path: str) -> None:
    add_to_file_list(conn, evidence_id, path, 1)
    write_file(tmp_path / "partition1", path.lstrip("/"), f"log of {path}\n".encode())


def _copied(manifest) -> list[str]:
    return sorted(f["logical_path"] for f in manifest["files"] if f.get("copy_status") == "ok")


def test_embedded_artifacts_matches_root_paths_literally(
    extractor_registry, case_context, evidence_db, tmp_path,
):
    """A % or _ in a root path is no wildcard: other folders' debug.log are not copied."""
    evidence_id = case_context.evidence_id
    _add_embedded_root(evidence_db, evidence_id, "/Apps/My_App/User Data")
    _add_embedded_root(evidence_db, evidence_id, "/Apps/100%/User Data")
    expected = [
        "/Apps/100%/User Data/debug.log",
        "/Apps/My_App/User Data/debug.log",
        "/Apps/My_App/debug.log",
    ]
    for path in expected + [
        # Matched by the unescaped patterns
        "/Apps/MyXApp/User Data/debug.log",
        "/Apps/MyXApp/debug.log",
        "/Apps/100 and more/User Data/debug.log",
    ]:
        _add_debug_log(evidence_db, evidence_id, tmp_path, path)

    ok, manifest, _, _ = _run(
        extractor_registry, EMBEDDED_ARTIFACTS, case_context, evidence_db, tmp_path,
    )

    assert ok is True
    assert _copied(manifest) == sorted(expected)
    assert manifest["status"] == "ok"


def test_embedded_artifacts_keeps_a_star_in_a_root_path_literal(
    extractor_registry, case_context, evidence_db, tmp_path,
):
    """A * is allowed in folder names on ext4 and HFS+: it is no wildcard, and
    an escaped _ next to it is not escaped a second time."""
    evidence_id = case_context.evidence_id
    _add_embedded_root(evidence_db, evidence_id, "/Apps/my_app*x/User Data")
    expected = [
        "/Apps/my_app*x/User Data/debug.log",
        "/Apps/my_app*x/debug.log",
    ]
    for path in expected + [
        # Matched if * were a wildcard
        "/Apps/my_appYYx/User Data/debug.log",
        "/Apps/my_appYYx/debug.log",
    ]:
        _add_debug_log(evidence_db, evidence_id, tmp_path, path)

    ok, manifest, _, _ = _run(
        extractor_registry, EMBEDDED_ARTIFACTS, case_context, evidence_db, tmp_path,
    )

    assert ok is True
    assert _copied(manifest) == sorted(expected)


def test_embedded_artifacts_leaves_out_a_root_too_long_for_a_query(
    extractor_registry, case_context, evidence_db, tmp_path,
):
    """Before #109 the query failed for every root and the run ended with error."""
    evidence_id = case_context.evidence_id
    long_root = "/ProgramData/" + "x" * 60_000 + "/User Data"
    _add_embedded_root(evidence_db, evidence_id, long_root)
    add_to_file_list(evidence_db, evidence_id, f"{long_root}/debug.log", 1)
    _add_embedded_root(evidence_db, evidence_id, SHORT_ROOT)
    _add_debug_log(evidence_db, evidence_id, tmp_path, f"{SHORT_ROOT}/debug.log")

    ok, manifest, callbacks, _ = _run(
        extractor_registry, EMBEDDED_ARTIFACTS, case_context, evidence_db, tmp_path,
    )

    assert ok is True
    callbacks.on_error.assert_not_called()
    assert manifest["status"] == "partial"
    notes = _root_notes(manifest["notes"])
    assert len(notes) == 1
    assert "60023 characters" in notes[0]
    # The debug.log of the other root is copied
    assert _copied(manifest) == [f"{SHORT_ROOT}/debug.log"]
    # The run log does not get the whole path
    assert all(len(text) < 2_000 for text in logged_texts(callbacks))


def test_embedded_artifacts_runs_no_query_without_a_root_to_search(
    extractor_registry, case_context, evidence_db, tmp_path,
):
    """Without path patterns the query would match every debug.log of the evidence."""
    evidence_id = case_context.evidence_id
    long_root = "/ProgramData/" + "x" * 60_000 + "/User Data"
    _add_embedded_root(evidence_db, evidence_id, long_root)
    _add_debug_log(evidence_db, evidence_id, tmp_path, "/Other/debug.log")

    ok, manifest, _, _ = _run(
        extractor_registry, EMBEDDED_ARTIFACTS, case_context, evidence_db, tmp_path,
    )

    assert ok is True
    assert manifest["files"] == []
    assert manifest["status"] == "partial"
    assert len(_root_notes(manifest["notes"])) == 1


# --- Helpers --------------------------------------------------------------------


def test_two_roots_that_start_alike_get_a_note_each(
    extractor_registry, case_context, evidence_db, tmp_path, collector,
):
    """Same partition, same length, same first 80 characters: two notes, not one."""
    prefix = "/ProgramData/" + "_" * 25_000
    for app in ("AppA", "AppB"):
        _add_root(evidence_db, case_context.evidence_id, f"{prefix}/{app}/User Data")

    _, manifest, callbacks, _ = _run(
        extractor_registry, "chromium_history", case_context, evidence_db, tmp_path,
    )

    assert len(_root_notes(manifest["notes"])) == 2
    assert len(_root_notes(_warnings(callbacks))) == 2
    assert manifest["status"] == "partial"



def test_record_discovery_notes_adds_each_note_once():
    manifest = {"status": "ok", "notes": ["earlier"]}
    callbacks = mock_callbacks()

    added = record_discovery_notes(manifest, callbacks, ["a", "b", "a"])
    added_again = record_discovery_notes(manifest, callbacks, ["b"])

    assert added == ["a", "b"]
    assert added_again == []
    assert manifest["notes"] == ["earlier", "a", "b"]
    assert manifest["status"] == "partial"
    assert [call.args for call in callbacks.on_log.call_args_list] == [
        ("a", "warning"), ("b", "warning"),
    ]


def test_record_discovery_notes_without_notes_changes_nothing():
    manifest = {"status": "ok", "notes": []}
    callbacks = mock_callbacks()

    assert record_discovery_notes(manifest, callbacks, []) == []

    assert manifest == {"status": "ok", "notes": []}
    callbacks.on_log.assert_not_called()


@pytest.mark.parametrize("status", ["partial", "cancelled", "error"])
def test_record_discovery_notes_keeps_a_status_other_than_ok(status):
    manifest = {"status": status, "notes": []}

    record_discovery_notes(manifest, mock_callbacks(), ["a"])

    assert manifest["status"] == status
    assert manifest["notes"] == ["a"]


def test_record_discovery_notes_logs_evidence_text_safely():
    callbacks = mock_callbacks()

    record_discovery_notes({"status": "ok"}, callbacks, ["root\nfake line" + "x" * 5_000])

    logged = callbacks.on_log.call_args.args[0]
    assert "\n" not in logged
    assert len(logged) < 2_000


def test_discovery_gives_the_roots_left_out(evidence_db, case_context):
    evidence_id = case_context.evidence_id
    _add_root(evidence_db, evidence_id, LONG_ROOT, partition_index=2)
    _add_root(evidence_db, evidence_id, SHORT_ROOT, partition_index=1)
    skipped: list[EmbeddedRoot] = []

    result, roots = discover_artifacts_with_embedded_roots(
        evidence_db, evidence_id,
        artifact="history", filename_patterns=["History"], path_patterns=["%Google%Chrome%"],
        skipped_roots=skipped,
    )

    assert sorted(root.root_path for root in roots) == sorted([LONG_ROOT, SHORT_ROOT])
    assert [(root.root_path, root.partition_index) for root in skipped] == [(LONG_ROOT, 2)]
    assert result.notes == [skipped_root_note(skipped[0])]
    assert [m.file_path for m in result.get_all_matches()] == [f"{SHORT_ROOT}/Default/History"]
