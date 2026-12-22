"""A search of Chromium Cache or Chromium Extensions that failed makes the run partial (#232).

What lies below a folder that could not be read is missing from the result.
For the disk cache folders, the cache files directly in an embedded root, the
extension manifests and the extension state files, the run log now has a
warning, the manifest a note with the partition, and the status is
``partial``, as for the CacheStorage search since #162 (its tests are in
test_cache_storage_every_browser.py). One note per browser (or embedded root)
and kind of search, whatever the number of failed patterns.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from extractors.browser.chromium._patterns import get_patterns
from extractors.browser.chromium._search_failures import report_failed_patterns
from extractors.browser.chromium.cache._discovery import discover_cache_directories
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from extractors.browser.chromium.extensions import ChromiumExtensionsExtractor
from extractors.browser.chromium.extensions._discovery import discover_extensions
from extractors.browser.chromium.extensions._preferences import parse_all_preferences
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

USER_DATA = "Users/alice/AppData/Local/Google/Chrome/User Data"
DEFAULT = f"{USER_DATA}/Default"
PROFILE_1 = f"{USER_DATA}/Profile 1"
EXTENSION_ID = "abcdefghijklmnopabcdefghijklmnop"
CEF_ROOT = "ProgramData/OtherApp/cache"
WEBVIEW2_ROOT = "Users/alice/AppData/Local/ExampleApp/EBWebView"


def cache_file(profile: str) -> str:
    return f"{profile}/Cache/Cache_Data/index"


def manifest_file(profile: str) -> str:
    return f"{profile}/Extensions/{EXTENSION_ID}/1.0_0/manifest.json"


def profile_files(profile: str) -> dict[str, bytes]:
    return {
        cache_file(profile): b"index of " + profile.encode(),
        manifest_file(profile): json.dumps(
            {"name": f"Extension of {profile}", "version": "1.0", "manifest_version": 3}
        ).encode(),
        f"{profile}/Preferences": json.dumps(
            {"extensions": {"settings": {EXTENSION_ID: {"state": 1}}}}
        ).encode(),
    }


class FailingFS(PartitionFS):
    """Searches whose pattern holds ``fail_on`` or ends with ``fail_end`` fail, and walks of ``fail_walk``."""

    fail_on: str | None = None
    fail_end: str | None = None
    fail_walk: str | None = None

    def search_error(self, pattern: str):
        fails = (self.fail_on and self.fail_on in pattern) or (
            self.fail_end and pattern.endswith(self.fail_end)
        )
        return RuntimeError("bad sector") if fails else None

    def walk_directory(self, dir_path: str):
        if self.fail_walk and self.fail_walk == dir_path.strip("/"):
            raise RuntimeError("bad sector")
        return super().walk_directory(dir_path)


def failing(**attributes):
    return type("ConfiguredFailingFS", (FailingFS,), attributes)


@pytest.fixture
def run(tmp_path, evidence_db, case_context, monkeypatch):
    """Runs an extractor (Chrome and embedded roots) on two partitions with
    the same files; the searches fail on partition 2 only."""

    def run_extractor(extractor, files: dict[str, bytes], fs_class):
        roots = make_partition_roots(tmp_path, count=2)
        for index, root in roots.items():
            for path, content in files.items():
                write_file(root, path, content)
                add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", index)

        def make_fs(root, partition_index, ewf_paths=None):
            cls = fs_class if partition_index == 2 else PartitionFS
            return cls(root, partition_index, ewf_paths)

        patch_open_ewf_partition(monkeypatch, roots, make_fs)
        name = extractor.metadata.name
        search_only(monkeypatch, name, ("chrome",))
        if name == "cache_simple":
            # The copy opens the partition in its workers; the subject is the search
            monkeypatch.setattr(extractor, "_run_concurrent_extraction", lambda *a, **k: None)
        callbacks = mock_callbacks()
        output_dir = tmp_path / "output"
        assert extractor.run_extraction(
            PartitionFS(roots[1], 1, EWF_PATHS), output_dir,
            {
                "evidence_conn": evidence_db,
                "evidence_id": case_context.evidence_id,
                "evidence_label": case_context.evidence_label,
            },
            callbacks,
        ) is True
        manifest_path = next(output_dir.rglob("manifest.json")) if name == "cache_simple" else (
            output_dir / "manifest.json"
        )
        return json.loads(manifest_path.read_text()), callbacks

    return run_extractor


def search_notes(manifest: dict) -> list[str]:
    return [
        note for note in manifest["notes"]
        if "could not be searched" in note or note.startswith("Error scanning")
    ]


def warnings(callbacks) -> list[str]:
    return [c.args[0] for c in callbacks.on_log.call_args_list if c.args[1:] == ("warning",)]


class TestRun:
    def test_disk_cache_folders(self, run):
        manifest, callbacks = run(
            CacheSimpleExtractor(), profile_files(DEFAULT), failing(fail_on="/Cache/Cache_Data"),
        )

        assert manifest["status"] == "partial"
        (note,) = search_notes(manifest)
        assert note.startswith("Google Chrome: ")
        assert " disk cache folder patterns could not be searched completely: bad sector" in note
        assert note.endswith("(partition 2)")
        assert note in warnings(callbacks)

    def test_cache_files_directly_in_an_embedded_root(self, run):
        files = {
            f"{CEF_ROOT}/History": b"x", f"{CEF_ROOT}/Cookies": b"x",
            f"{CEF_ROOT}/index": b"x", f"{CEF_ROOT}/data_0": b"x",
        }

        manifest, callbacks = run(CacheSimpleExtractor(), files, failing(fail_walk=CEF_ROOT))

        assert manifest["status"] == "partial"
        (note,) = search_notes(manifest)
        assert note.startswith("Error scanning embedded root '")
        assert CEF_ROOT in note
        assert note.endswith("for cache files: bad sector (partition 2)")
        assert note in warnings(callbacks)

    @pytest.mark.parametrize("fail_end, what", [
        ("/manifest.json", "extension manifest"),
        ("Preferences", "extension state file"),
    ], ids=["manifests", "state-files"])
    def test_extensions(self, run, fail_end, what):
        manifest, callbacks = run(
            ChromiumExtensionsExtractor(), profile_files(DEFAULT), failing(fail_end=fail_end),
        )

        assert manifest["status"] == "partial"
        (note,) = search_notes(manifest)
        assert note.startswith("Google Chrome: ")
        assert f" {what} patterns could not be searched completely: bad sector" in note
        assert note.endswith("(partition 2)")
        assert note in warnings(callbacks)
        # Partition 1 is complete; on partition 2 the other search still gives its files
        found = {(e["partition_index"], e["enabled"]) for e in manifest["extensions"]}
        states = {f["partition_index"] for f in manifest["preferences_files"]}
        if what == "extension manifest":
            assert (1, 1) in found
            assert states == {1, 2}
        else:
            assert found == {(1, 1), (2, None)}
            assert states == {1}

    @pytest.mark.parametrize("extractor", [CacheSimpleExtractor, ChromiumExtensionsExtractor])
    def test_a_pattern_without_a_result_gives_no_note(self, run, extractor):
        manifest, callbacks = run(extractor(), profile_files(DEFAULT), failing())

        assert manifest["status"] == "ok"
        assert search_notes(manifest) == []
        assert not [line for line in warnings(callbacks) if "searched" in line]


def discover(kind: str, fs, notes, tmp_path, embedded_roots=None, browsers=("chrome",)):
    """The paths one kind of search finds, with its notes in ``notes``."""
    callbacks = mock_callbacks()
    if kind == "cache":
        found = discover_cache_directories(
            fs, list(browsers), callbacks, embedded_roots=embedded_roots, discovery_notes=notes,
        )
        paths = {f["path"] for folder in found for f in folder["files"]}
    elif kind == "manifests":
        found = discover_extensions(
            fs, list(browsers), callbacks, embedded_roots=embedded_roots, discovery_notes=notes,
        )
        paths = {item["source_path"] for item in found}
    else:
        output_dir = tmp_path / "copies"
        output_dir.mkdir()
        found = parse_all_preferences(
            fs, list(browsers), output_dir, callbacks, embedded_roots=embedded_roots,
            partition_index=1, used_output_names=set(), discovery_notes=notes,
        )
        paths = {item["source_path"] for item in found["files_parsed"]}
    return paths, callbacks


FOUND_BY = {
    "cache": cache_file,
    "manifests": manifest_file,
    "state": lambda profile: f"{profile}/Preferences",
}


@pytest.fixture
def partition(tmp_path) -> Path:
    root = tmp_path / "p1"
    for profile in (DEFAULT, PROFILE_1, f"{WEBVIEW2_ROOT}/Default", f"{CEF_ROOT}/Default"):
        for path, content in profile_files(profile).items():
            write_file(root, path, content)
    return root


@pytest.mark.parametrize("kind", list(FOUND_BY))
class TestNotes:
    def test_what_the_other_patterns_find_is_kept(self, kind, partition, tmp_path):
        notes: list[str] = []

        paths, _ = discover(kind, failing(fail_on="/Profile *")(partition, 1), notes, tmp_path)

        assert paths == {FOUND_BY[kind](DEFAULT)}
        # CacheStorage keeps its note per pattern (#162)
        assert len([n for n in notes if not n.startswith("Service Worker CacheStorage: ")]) == 1

    def test_many_failed_patterns_of_a_browser_give_one_note(self, kind, partition, tmp_path):
        notes: list[str] = []

        paths, _ = discover(
            kind, failing(fail_on="Users/")(partition, 1), notes, tmp_path, browsers=("chrome", "edge"),
        )

        assert paths == set()
        own = [n for n in notes if not n.startswith("Service Worker CacheStorage: ")]
        assert [n.split(":")[0] for n in own] == ["Google Chrome", "Microsoft Edge"]
        assert all(int(n.split(": ")[1].split(" of ")[0]) > 1 for n in own)

    def test_each_embedded_root_has_its_own_note(self, kind, partition, tmp_path):
        notes: list[str] = []
        roots = [f"/{WEBVIEW2_ROOT}", f"/{CEF_ROOT}"]

        paths, _ = discover(
            kind, failing(fail_on="ExampleApp")(partition, 1), notes, tmp_path,
            embedded_roots=roots, browsers=(),
        )

        assert {p.lstrip("/") for p in paths} == {FOUND_BY[kind](f"{CEF_ROOT}/Default")}
        own = [n for n in notes if not n.startswith("Service Worker CacheStorage: ")]
        assert len(own) == 1
        assert own[0].startswith(f"Embedded root '/{WEBVIEW2_ROOT}': ")

    def test_without_a_list_the_note_is_a_warning_of_the_run_log(self, kind, partition, tmp_path):
        _, callbacks = discover(kind, failing(fail_on="/Profile *")(partition, 1), None, tmp_path)

        assert [line for line in warnings(callbacks) if line.startswith("Google Chrome: ")]


class WalkEndsEarlyFS(PartitionFS):
    """Every walk gives its files, then an error (a subfolder read last fails)."""

    def walk_directory(self, dir_path: str):
        yield from super().walk_directory(dir_path)
        raise RuntimeError("bad sector")


class TestCacheFolderThatCannotBeRead:
    """The search finds the cache folder, but its files cannot be listed."""

    def test_the_files_listed_before_the_error_are_kept_and_noted(self, partition, tmp_path):
        notes: list[str] = []

        paths, _ = discover("cache", WalkEndsEarlyFS(partition, 1), notes, tmp_path)

        assert paths == {cache_file(DEFAULT), cache_file(PROFILE_1)}
        (note,) = notes
        assert note.startswith("Google Chrome: ") and "bad sector" in note

    def test_the_other_folders_of_the_pattern_are_kept(self, partition, tmp_path):
        """One pattern finds the folders of all users."""
        bob = DEFAULT.replace("alice", "bob")
        write_file(partition, cache_file(bob), b"x")
        notes: list[str] = []

        class AliceCannotBeRead(PartitionFS):
            def walk_directory(self, dir_path: str):
                if "alice" in dir_path:
                    raise RuntimeError("bad sector")
                return super().walk_directory(dir_path)

            def iter_paths(self, glob_pattern: str):
                raise RuntimeError("bad sector")

        paths, _ = discover("cache", AliceCannotBeRead(partition, 1), notes, tmp_path)

        assert paths == {cache_file(bob)}
        assert len(notes) == 1

    def test_an_embedded_root_keeps_its_cache_files_too(self, tmp_path):
        """The walk of the root goes through the whole profile of the application."""
        root = tmp_path / "p1"
        for name in ("index", "data_0", "Local Storage/leveldb/000003.log"):
            write_file(root, f"{CEF_ROOT}/{name}", b"x")
        notes: list[str] = []

        paths, callbacks = discover(
            "cache", WalkEndsEarlyFS(root, 1), notes, tmp_path, embedded_roots=[CEF_ROOT], browsers=(),
        )

        assert paths == {f"{CEF_ROOT}/index", f"{CEF_ROOT}/data_0"}
        assert notes == [f"Error scanning embedded root '{CEF_ROOT}' for cache files: bad sector"]

    def test_a_cache_folder_that_leads_out_of_the_evidence_is_noted(self, partition, tmp_path):
        outside = tmp_path / "outside"
        write_file(outside, "index", b"x")
        bob = DEFAULT.replace("alice", "bob")
        (partition / bob).mkdir(parents=True)
        (partition / bob / "Cache").symlink_to(outside, target_is_directory=True)
        notes: list[str] = []

        paths, _ = discover("cache", PartitionFS(partition, 1), notes, tmp_path)

        assert paths == {cache_file(DEFAULT), cache_file(PROFILE_1)}
        (note,) = notes
        assert "outside" in note


class TestReportFailedPatterns:
    def test_text_of_the_note(self):
        notes: list[str] = []
        first, second = RuntimeError("bad sector"), RuntimeError("read timeout")

        report_failed_patterns(
            "Google Chrome", "extension manifest", ["a/*", "b/*", "b/*", "c/*", "d/*"],
            {"b/*": first, "c/*": second, "d/*": first, "of/another/browser": second},
            notes, mock_callbacks(),
        )

        assert notes == [
            "Google Chrome: 3 of 4 extension manifest patterns could not be searched completely: "
            "bad sector (first pattern: 'b/*') (other errors: 1)"
        ]

    def test_nothing_failed(self):
        notes: list[str] = []
        callbacks = mock_callbacks()

        report_failed_patterns("Google Chrome", "x", get_patterns("chrome", "cache"), {}, notes, callbacks)

        assert notes == []
        callbacks.on_log.assert_not_called()
