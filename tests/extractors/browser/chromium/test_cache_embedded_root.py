"""Chromium Cache: what is taken from an embedded Chromium root (#129).

An embedded root is the profile folder of an application with its own
Chromium (Electron, CEF/CefSharp, WebView2). Besides the cache folders under
the root (``Default/Cache/Cache_Data``, ``Cache`` ...), discovery checks the
root itself for a CEF flat layout, with the cache files directly in it. That
check walked the whole root and returned every file below it as a cache
file: History, Cookies, Local Storage and so on were copied by Chromium
Cache. Only the cache files directly in the root are taken now.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from extractors.browser.chromium.cache._discovery import (
    discover_cache_directories,
    scan_flat_cache_root,
)
from tests.fixtures.file_list_discovery import EWF_PATHS, PartitionFS, mock_callbacks, write_file

ROOT = "ProgramData/SomeApp/User Data"
CACHE_DATA = f"{ROOT}/Default/Cache/Cache_Data"

# The layout of the issue: a normal profile below the root
PROFILE_FILES = [
    f"{ROOT}/Local State",
    f"{ROOT}/Default/History",
    f"{ROOT}/Default/Preferences",
    f"{ROOT}/Default/Network/Cookies",
    f"{ROOT}/Default/Local Storage/leveldb/000003.log",
]
CACHE_FILES = [
    f"{CACHE_DATA}/index",
    f"{CACHE_DATA}/f_000001",
    f"{CACHE_DATA}/0123456789abcdef_0",
    f"{CACHE_DATA}/index-dir/the-real-index",
]

CEF_ROOT = "Users/alice/AppData/Local/SomeCefApp/cache"
CEF_CACHE_FILES = [
    f"{CEF_ROOT}/index",
    f"{CEF_ROOT}/data_0",
    f"{CEF_ROOT}/data_1",
    f"{CEF_ROOT}/data_2",
    f"{CEF_ROOT}/data_3",
    f"{CEF_ROOT}/f_000001",
    f"{CEF_ROOT}/0123456789abcdef_0",
    f"{CEF_ROOT}/0123456789abcdef_1",
    f"{CEF_ROOT}/index-dir/the-real-index",
]
CEF_OTHER_FILES = [
    f"{CEF_ROOT}/Cookies",
    f"{CEF_ROOT}/Visited Links",
    f"{CEF_ROOT}/debug.log",
    f"{CEF_ROOT}/Local Storage/https_example.com_0.localstorage",
    f"{CEF_ROOT}/Local Storage/leveldb/000003.log",
    # A nested folder with names like cache files is not the root's cache
    f"{CEF_ROOT}/GPUCache/index",
    f"{CEF_ROOT}/GPUCache/data_0",
    f"{CEF_ROOT}/Code Cache/js/index",
    f"{CEF_ROOT}/Code Cache/js/0123456789abcdef_0",
]

CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
CHROME_FILES = [
    f"{CHROME}/Cache/Cache_Data/index",
    f"{CHROME}/Cache/Cache_Data/f_000001",
    f"{CHROME}/Cache/Cache_Data/0123456789abcdef_0",
    f"{CHROME}/Cache/Cache_Data/index-dir/the-real-index",
    f"{CHROME}/History",
    f"{CHROME}/Network/Cookies",
]


def make_fs(kind: str, root: Path, paths) -> MountedFS:
    """Directory evidence, or a directory standing for a partition of an E01 image."""
    for path in paths:
        write_file(root, path, b"content of " + path.encode())
    if kind == "directory":
        return MountedFS(root)
    return PartitionFS(root, 2, EWF_PATHS)


def found_files(dirs) -> set[str]:
    return {f["path"] for d in dirs for f in d["files"]}


@pytest.fixture(params=["directory", "ewf_partition"])
def kind(request):
    return request.param


class TestEmbeddedRootWithProfile:
    """Acceptance: a root with a normal profile gives only its cache folders' files."""

    def test_only_cache_files_are_found(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, PROFILE_FILES + CACHE_FILES)

        dirs = discover_cache_directories(
            fs, ["chrome"], mock_callbacks(),
            include_disk_cache=True, include_cache_storage=False,
            embedded_roots=[ROOT],
        )

        assert found_files(dirs) == set(CACHE_FILES)
        assert {d["path"] for d in dirs} == {CACHE_DATA, f"{CACHE_DATA}/index-dir"}
        assert {d["browser"] for d in dirs} == {"chromium_embedded"}
        assert {d["cache_type"] for d in dirs} == {"disk_cache"}

    def test_root_without_cache_files_in_it_gives_nothing_for_the_root(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, PROFILE_FILES + CACHE_FILES)

        assert scan_flat_cache_root(fs, ROOT, "chromium_embedded", mock_callbacks()) == []

    def test_root_with_only_profile_files_gives_nothing(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, PROFILE_FILES)

        dirs = discover_cache_directories(
            fs, ["chrome"], mock_callbacks(), embedded_roots=[ROOT],
        )

        assert dirs == []

    def test_entry_files_without_index_or_block_files_do_not_make_a_cache(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, PROFILE_FILES + [f"{ROOT}/0123456789abcdef_0"])

        assert scan_flat_cache_root(fs, ROOT, "chromium_embedded", mock_callbacks()) == []

    def test_rejected_root_is_named_in_the_run_log(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, PROFILE_FILES)
        callbacks = mock_callbacks()

        scan_flat_cache_root(fs, f"{ROOT}\nfake line", "chromium_embedded", callbacks)
        scan_flat_cache_root(fs, ROOT, "chromium_embedded", callbacks)

        messages = [call.args[0] for call in callbacks.on_log.call_args_list]
        assert f"Embedded root '{ROOT}': no cache index or block files directly in the root" in messages
        assert all("\n" not in message for message in messages)

    @pytest.mark.parametrize("name", ["f_notes.txt", "f_00001", "f_00000g", "data_4"])
    def test_names_that_are_not_cache_markers_do_not_make_a_cache(self, kind, tmp_path, name):
        fs = make_fs(kind, tmp_path, PROFILE_FILES + [f"{ROOT}/{name}"])

        assert scan_flat_cache_root(fs, ROOT, "chromium_embedded", mock_callbacks()) == []


class TestFlatCefLayout:
    """Acceptance: cache files directly in the root are still found, alone."""

    def test_cache_files_in_the_root_are_found_without_the_others(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, CEF_CACHE_FILES + CEF_OTHER_FILES)

        dirs = scan_flat_cache_root(fs, CEF_ROOT, "chromium_embedded", mock_callbacks())

        assert found_files(dirs) == set(CEF_CACHE_FILES)
        assert {d["path"] for d in dirs} == {CEF_ROOT, f"{CEF_ROOT}/index-dir"}
        root_dir = next(d for d in dirs if d["path"] == CEF_ROOT)
        assert root_dir["browser"] == "chromium_embedded"
        assert root_dir["cache_type"] == "disk_cache"
        assert sorted(f["filename"] for f in root_dir["files"]) == sorted(
            Path(p).name for p in CEF_CACHE_FILES if "/index-dir/" not in p
        )

    def test_discovery_takes_the_root_cache_but_no_other_root_file(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, CEF_CACHE_FILES + CEF_OTHER_FILES)

        dirs = discover_cache_directories(
            fs, ["chrome"], mock_callbacks(), embedded_roots=[CEF_ROOT],
        )

        found = found_files(dirs)
        assert set(CEF_CACHE_FILES) <= found
        assert not found & {
            f"{CEF_ROOT}/Cookies", f"{CEF_ROOT}/Visited Links", f"{CEF_ROOT}/debug.log",
            f"{CEF_ROOT}/Local Storage/https_example.com_0.localstorage",
            f"{CEF_ROOT}/Local Storage/leveldb/000003.log",
            f"{CEF_ROOT}/GPUCache/index", f"{CEF_ROOT}/GPUCache/data_0",
            f"{CEF_ROOT}/Code Cache/js/index", f"{CEF_ROOT}/Code Cache/js/0123456789abcdef_0",
        }

    @pytest.mark.parametrize("marker", ["index", "data_1", "f_000001"])
    def test_each_marker_makes_the_root_a_cache(self, kind, tmp_path, marker):
        fs = make_fs(kind, tmp_path, [f"{CEF_ROOT}/{marker}", f"{CEF_ROOT}/Cookies"])

        dirs = scan_flat_cache_root(fs, CEF_ROOT, "chromium_embedded", mock_callbacks())

        assert found_files(dirs) == {f"{CEF_ROOT}/{marker}"}

    @pytest.mark.parametrize("given", [f"/{CEF_ROOT}", f"{CEF_ROOT}/", CEF_ROOT.replace("/", "\\")])
    def test_root_path_forms_of_the_file_list(self, kind, tmp_path, given):
        """fls writes absolute paths; a root may also come with a trailing or back slash."""
        fs = make_fs(kind, tmp_path, CEF_CACHE_FILES + CEF_OTHER_FILES)

        dirs = scan_flat_cache_root(fs, given, "chromium_embedded", mock_callbacks())

        assert found_files(dirs) == set(CEF_CACHE_FILES)

    def test_root_case_differs_from_the_filesystem(self, kind, tmp_path):
        """The root is matched against the walked paths without case (NTFS)."""
        fs = make_fs(kind, tmp_path, CEF_CACHE_FILES + CEF_OTHER_FILES)
        walked = []
        original_walk = fs.walk_directory

        def walk_with_other_case(dir_path):
            walked.append(dir_path)
            return original_walk(CEF_ROOT)

        fs.walk_directory = walk_with_other_case

        dirs = scan_flat_cache_root(fs, CEF_ROOT.upper(), "chromium_embedded", mock_callbacks())

        assert walked == [CEF_ROOT.upper()]
        assert found_files(dirs) == set(CEF_CACHE_FILES)

    def test_root_that_does_not_exist_gives_nothing(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, CEF_CACHE_FILES)

        assert scan_flat_cache_root(fs, "ProgramData/Missing", "chromium_embedded", mock_callbacks()) == []

    def test_failed_walk_is_logged_and_gives_nothing(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, CEF_CACHE_FILES)
        callbacks = mock_callbacks()

        def failing_walk(dir_path):
            raise OSError("read error\nsecond line")

        fs.walk_directory = failing_walk

        assert scan_flat_cache_root(fs, CEF_ROOT, "chromium_embedded", callbacks) == []
        messages = [call.args[0] for call in callbacks.on_log.call_args_list]
        assert any("Error scanning embedded root" in m for m in messages)
        assert all("\n" not in m for m in messages)

    def test_directory_evidence_opened_through_a_symlink(self, tmp_path):
        """MountedFS gives the walked files relative to the unresolved folder
        ("../real/<root>/index"); the root is still found in them."""
        real = tmp_path / "real"
        real.mkdir()
        for path in CEF_CACHE_FILES + CEF_OTHER_FILES:
            write_file(real, path, b"content of " + path.encode())
        link = tmp_path / "link"
        link.symlink_to(real, target_is_directory=True)
        fs = MountedFS(link)

        dirs = scan_flat_cache_root(fs, CEF_ROOT, "chromium_embedded", mock_callbacks())

        found = found_files(dirs)
        assert {Path(p).name for p in found} == {Path(p).name for p in CEF_CACHE_FILES}
        assert len(found) == len(CEF_CACHE_FILES)
        # Each path found can be read from the evidence
        for path in found:
            assert fs.read_file(path) == b"content of " + path.split("real/", 1)[-1].encode()

    def test_root_is_not_looked_up_as_a_glob_pattern(self, tmp_path):
        """The root is walked by its path: a ``*`` in a folder name is no wildcard."""
        fs = make_fs("ewf_partition", tmp_path, [
            "ProgramData/AppX/cache/index",
            "ProgramData/AppX/cache/f_000001",
        ])

        dirs = scan_flat_cache_root(fs, "ProgramData/App*/cache", "chromium_embedded", mock_callbacks())

        assert dirs == []
        assert fs.scanned_patterns == []


class TestBrowserProfilesUnchanged:
    """Acceptance: Chrome, Edge ... profiles give the same result as before."""

    def test_chrome_cache_folders_are_found_as_before(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, CHROME_FILES)

        dirs = discover_cache_directories(fs, ["chrome"], mock_callbacks())

        assert found_files(dirs) == {p for p in CHROME_FILES if "/Cache/" in p}
        assert {d["browser"] for d in dirs} == {"chrome"}

    def test_chrome_next_to_an_embedded_root(self, kind, tmp_path):
        fs = make_fs(kind, tmp_path, CHROME_FILES + PROFILE_FILES + CACHE_FILES)

        dirs = discover_cache_directories(
            fs, ["chrome"], mock_callbacks(), embedded_roots=[ROOT],
        )

        assert found_files(dirs) == {p for p in CHROME_FILES if "/Cache/" in p} | set(CACHE_FILES)
