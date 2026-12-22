"""Chromium Cache and Chromium Extensions search a partition once, not once per pattern (issue #225).

The discovery of both extractors called ``iter_paths`` for every pattern:
thousands of searches per partition, almost all without a result. It now
passes all patterns to ``EvidenceFS.search_paths``. What is found must not
change, so the tests here run the discovery twice on the same material: on
a file system that answers ``search_paths`` with one ``iter_paths`` call per
pattern (the search before #225), and on the file system classes with their
own search. The cache folders, the manifests and the state files, with the
browser and the profile of each, must be the same.

The material has every browser of ``CHROMIUM_BROWSERS`` with two users, a
``Default`` and a numbered profile, the older flat layout of Opera, and two
embedded roots (WebView2 with a profile folder, CEF flat with a wildcard
character in its path).
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from core.evidence_fs import EvidenceFS, PyEwfTskFS
from extractors.browser.chromium._patterns import (
    CHROMIUM_BROWSERS,
    get_all_browsers,
    get_browser_display_name,
    get_patterns,
)
from extractors.browser.chromium.cache._discovery import (
    cache_storage_origin_patterns,
    discover_cache_directories,
)
from extractors.browser.chromium.extensions._discovery import discover_extensions, manifest_patterns
from extractors.browser.chromium.extensions._preferences import (
    parse_all_preferences,
    state_file_patterns,
)
from tests.fixtures.file_list_discovery import PartitionFS, mock_callbacks, write_file
from tests.fixtures.tsk_stand_in import tsk_fs

ORIGIN = "0a1b2c3d4e5f60718293a4b5c6d7e8f9a0b1c2d3"
CACHE_ID = "7f6e5d4c-3b2a-1908-a7b6-c5d4e3f2a1b0"
EXTENSION_ID = "abcdefghijklmnopabcdefghijklmnop"
WEBVIEW2_ROOT = "Users/alice/AppData/Local/ExampleApp/EBWebView"
# A wildcard character in the path of the root: the patterns escape it
CEF_ROOT = "ProgramData/Other [x] App/cache"
EMBEDDED_ROOTS = [f"/{WEBVIEW2_ROOT}", f"/{CEF_ROOT}"]
USERS = ("alice", "Bob")


def profile_files(profile: str, name: str) -> dict[str, bytes]:
    """The files of one profile folder: disk cache, CacheStorage, an extension, the state files."""
    manifest = json.dumps({"name": f"Extension of {name}", "version": "1.0", "manifest_version": 3})
    state = json.dumps({"extensions": {"settings": {EXTENSION_ID: {"state": 1}}}})
    storage = f"{profile}/Service Worker/CacheStorage/{ORIGIN}/{CACHE_ID}"
    return {
        f"{profile}/Cache/Cache_Data/index": b"index",
        f"{profile}/Cache/Cache_Data/f_000001": b"data",
        f"{storage}/index": b"index",
        f"{storage}/0123456789abcdef_0": b"entry",
        f"{storage}/index-dir/the-real-index": b"real index",
        f"{profile}/Extensions/{EXTENSION_ID}/1.0_0/manifest.json": manifest.encode(),
        # Further down than the pattern goes: not a manifest of an extension
        f"{profile}/Extensions/{EXTENSION_ID}/1.0_0/node_modules/x/manifest.json": manifest.encode(),
        f"{profile}/Secure Preferences": state.encode(),
        f"{profile}/Preferences": state.encode(),
    }


def material() -> dict[str, bytes]:
    files: dict[str, bytes] = {}
    for browser, info in CHROMIUM_BROWSERS.items():
        # The roots come with and without a leading "/"
        roots = list(dict.fromkeys(root.lstrip("/") for root in info["profile_roots"]))
        for root, user in zip(roots, USERS):
            root = root.replace("*", user)
            files.update(profile_files(f"{root}/Default", browser))
            files.update(profile_files(f"{root}/Profile 1", browser))
            if info.get("older_flat_layout"):
                files.update(profile_files(root, browser))
        for root in info.get("cache_roots", [])[:1]:
            files[f"{root.lstrip('/').replace('*', 'alice')}/Default/Cache/Cache_Data/index"] = b"index"
    files.update(profile_files(f"{WEBVIEW2_ROOT}/Default", "webview2"))
    files.update(profile_files(CEF_ROOT, "cef"))
    # The cache of a flat CEF root lies in the root itself
    files[f"{CEF_ROOT}/index"] = b"index"
    files[f"{CEF_ROOT}/data_0"] = b"data"
    return files


@pytest.fixture(scope="module")
def partition(tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("one_search") / "p1"
    for path, content in material().items():
        write_file(root, path, content)
    return root


class Counting:
    """Counts the searches of a file system class."""

    def __init__(self, *arguments, **keywords) -> None:
        super().__init__(*arguments, **keywords)
        self._count()

    def _count(self) -> None:
        self.one_pattern_searches = 0
        self.many_pattern_searches: list[int] = []

    def iter_paths(self, glob_pattern: str):
        self.one_pattern_searches += 1
        return super().iter_paths(glob_pattern)

    def search_paths(self, patterns):
        patterns = list(patterns)
        self.many_pattern_searches.append(len(patterns))
        return super().search_paths(patterns)


class CountingTskFS(Counting, PyEwfTskFS):
    pass


class OneByOneTskFS(CountingTskFS):
    """``search_paths`` as before #225: one ``iter_paths`` call per pattern."""

    def search_paths(self, patterns):
        patterns = list(patterns)
        self.many_pattern_searches.append(len(patterns))
        return EvidenceFS.search_paths(self, patterns)


class CountingPartitionFS(Counting, PartitionFS):
    pass


def image_fs(root: Path, cls=CountingTskFS):
    """The partition as ``PyEwfTskFS`` reads it (directory stand-in for The Sleuth Kit)."""
    fs = object.__new__(cls)
    fs.__dict__.update(tsk_fs(root).__dict__)
    fs._count()
    return fs


def folder_fs(root: Path) -> CountingPartitionFS:
    """The partition as ``MountedFS`` reads it."""
    return CountingPartitionFS(root, 1)


def cache_folders(fs):
    return discover_cache_directories(
        fs, get_all_browsers(), mock_callbacks(), embedded_roots=EMBEDDED_ROOTS, discovery_notes=[],
    )


def extensions(fs):
    return discover_extensions(
        fs, get_all_browsers(), mock_callbacks(), embedded_roots=EMBEDDED_ROOTS,
    )


def state_files(fs, output_dir: Path):
    output_dir.mkdir()
    result = parse_all_preferences(
        fs, get_all_browsers(), output_dir, mock_callbacks(),
        embedded_roots=EMBEDDED_ROOTS, partition_index=1, used_output_names=set(),
    )
    for info in result["files_parsed"]:
        info["dest_path"] = Path(info["dest_path"]).name
    return result


def in_fixed_order(folders):
    """Cache folders without the order of the host: a folder is listed in
    another order by ``MountedFS`` than by the stand-in for an image."""
    return sorted(
        (
            {**folder, "files": sorted(folder["files"], key=lambda item: item["path"])}
            for folder in folders
        ),
        key=lambda folder: (folder["browser"], folder["cache_type"], folder["path"]),
    )


# ---------------------------------------------------------------------------
# The same as with one search per pattern
# ---------------------------------------------------------------------------


class TestSameAsOneSearchPerPattern:
    def test_cache_folders(self, partition):
        before = cache_folders(image_fs(partition, OneByOneTskFS))

        assert cache_folders(image_fs(partition)) == before
        assert in_fixed_order(cache_folders(folder_fs(partition))) == in_fixed_order(before)

        # Every browser, both kinds of cache, the embedded roots, their profiles
        found = {(folder["browser"], folder["cache_type"]) for folder in before}
        assert found == {
            (browser, cache_type)
            for browser in [*get_all_browsers(), "chromium_embedded"]
            for cache_type in ("disk_cache", "cache_storage")
        }
        assert {folder["profile"] for folder in before if folder["browser"] == "chrome"} == {
            "Default", "Profile 1",
        }
        embedded = sorted(folder["path"] for folder in before if folder["browser"] == "chromium_embedded")
        assert f"{WEBVIEW2_ROOT}/Default/Cache/Cache_Data" in embedded
        assert CEF_ROOT in embedded  # the cache files in the root itself (#129)
        assert f"{CEF_ROOT}/Service Worker/CacheStorage/{ORIGIN}/{CACHE_ID}" in embedded

    def test_extension_manifests(self, partition):
        before = extensions(image_fs(partition, OneByOneTskFS))

        assert extensions(image_fs(partition)) == before
        by_path = lambda found: sorted(found, key=lambda item: (item["browser"], item["source_path"]))  # noqa: E731
        assert by_path(extensions(folder_fs(partition))) == by_path(before)

        assert {item["browser"] for item in before} == {*get_all_browsers(), "chromium_embedded"}
        assert {item["profile"] for item in before if item["browser"] == "chrome"} == {"Default", "Profile 1"}
        assert not [item for item in before if "node_modules" in item["source_path"]]
        assert all(item["extension_id"] == EXTENSION_ID for item in before)

    def test_extension_state_files(self, partition, tmp_path):
        before = state_files(image_fs(partition, OneByOneTskFS), tmp_path / "before")

        assert state_files(image_fs(partition), tmp_path / "image") == before
        on_folder = state_files(folder_fs(partition), tmp_path / "folder")
        by_path = lambda files: sorted(files, key=lambda item: (item["browser"], item["source_path"]))  # noqa: E731
        assert by_path(on_folder["files_parsed"]) == by_path(before["files_parsed"])
        assert on_folder["extensions"] == before["extensions"]
        assert on_folder["failed_files"] == before["failed_files"] == []

        assert {item["browser"] for item in before["files_parsed"]} == {
            *get_all_browsers(), "chromium_embedded",
        }
        assert {item["file_kind"] for item in before["files_parsed"]} == {
            "secure_preferences", "preferences",
        }


# ---------------------------------------------------------------------------
# The number of searches
# ---------------------------------------------------------------------------


class TestNumberOfSearches:
    @pytest.mark.parametrize("make_fs", [image_fs, folder_fs], ids=["PyEwfTskFS", "MountedFS"])
    def test_cache_discovery(self, partition, make_fs):
        fs = make_fs(partition)

        cache_folders(fs)

        # One search for the folders of all browsers and roots, and one per
        # browser (and per root) for the files below its CacheStorage origins
        assert fs.one_pattern_searches == 0
        assert len(fs.many_pattern_searches) == 1 + len(get_all_browsers()) + len(EMBEDDED_ROOTS)
        assert fs.many_pattern_searches[0] > 3000

    @pytest.mark.parametrize("make_fs", [image_fs, folder_fs], ids=["PyEwfTskFS", "MountedFS"])
    def test_extension_discovery(self, partition, make_fs, tmp_path):
        fs = make_fs(partition)

        extensions(fs)
        state_files(fs, tmp_path / "output")

        assert fs.one_pattern_searches == 0
        assert len(fs.many_pattern_searches) == 2
        assert min(fs.many_pattern_searches) > 500

    def test_no_folder_of_an_image_is_listed_twice_in_one_search(self, partition):
        fs = image_fs(partition)
        patterns = [
            pattern
            for browser in get_all_browsers()
            for pattern in (
                *get_patterns(browser, "cache"),
                *cache_storage_origin_patterns(get_patterns(browser, "cache_storage")),
                *manifest_patterns(browser),
                *(pattern for pattern, _kind in state_file_patterns(browser)),
            )
        ]

        search = fs.search_paths(patterns)

        listed = fs._fs.listed
        assert len(listed) == len(set(listed)) == search.folders_listed
        # The search before #225 opened a folder for almost every level of
        # every pattern
        assert len(listed) < len(patterns) / 4


# ---------------------------------------------------------------------------
# The run log
# ---------------------------------------------------------------------------


def log_lines(callbacks) -> list[str]:
    return [str(call.args[0]) for call in callbacks.on_log.call_args_list]


class TestRunLog:
    def test_cache_discovery_has_one_line_per_browser_and_none_for_a_pattern_without_a_result(self, partition):
        callbacks = mock_callbacks()

        found = discover_cache_directories(
            folder_fs(partition), get_all_browsers(), callbacks, embedded_roots=EMBEDDED_ROOTS,
        )

        lines = log_lines(callbacks)
        for browser in get_all_browsers():
            summary = [
                line for line in lines
                if line.startswith(f"{get_browser_display_name(browser)}: ") and "patterns searched" in line
            ]
            assert len(summary) == 1, browser
            assert " cache folder patterns searched, " in summary[0]
            assert not summary[0].endswith(" 0 with a result")
        assert len([line for line in lines if line.startswith("Embedded root '")
                    and "patterns searched" in line]) == len(EMBEDDED_ROOTS)
        # A line of its own only for a pattern that found something
        pattern_lines = [line for line in lines if line.startswith("Pattern '")]
        assert pattern_lines
        assert not [line for line in pattern_lines if ": 0 cache " in line]
        disk_cache_folders = [folder for folder in found if folder["cache_type"] == "disk_cache"]
        assert len(pattern_lines) < 4 * len(disk_cache_folders)

    def test_a_browser_that_is_not_there_has_its_line_too(self, tmp_path):
        root = tmp_path / "p1"
        write_file(root, "Users/alice/readme.txt", b"x")
        callbacks = mock_callbacks()

        found = discover_cache_directories(folder_fs(root), ["chrome", "vivaldi"], callbacks)

        assert found == []
        lines = log_lines(callbacks)
        chrome = len(dict.fromkeys(
            [*get_patterns("chrome", "cache"),
             *cache_storage_origin_patterns(get_patterns("chrome", "cache_storage"))]
        ))
        assert f"Google Chrome: {chrome:d} cache folder patterns searched, 0 with a result" in lines
        assert [line for line in lines if line.startswith("Vivaldi: ")]
        assert not [line for line in lines if line.startswith("Pattern '")]

    def test_extension_discovery_has_one_line_per_browser_and_kind(self, partition, tmp_path):
        callbacks = mock_callbacks()
        fs = folder_fs(partition)

        discover_extensions(fs, get_all_browsers(), callbacks, embedded_roots=EMBEDDED_ROOTS)
        (tmp_path / "output").mkdir()
        parse_all_preferences(
            fs, get_all_browsers(), tmp_path / "output", callbacks,
            embedded_roots=EMBEDDED_ROOTS, partition_index=1, used_output_names=set(),
        )

        lines = log_lines(callbacks)
        for label in [*map(get_browser_display_name, get_all_browsers()), "Embedded Chromium roots"]:
            for what in ("extension manifest", "extension state file"):
                summary = [
                    line for line in lines
                    if line.startswith(f"{label}: ") and f" {what} patterns searched, " in line
                ]
                assert len(summary) == 1, (label, what)
                assert not summary[0].endswith(" 0 with a result")

    def test_a_search_that_failed_is_counted_in_the_line(self, tmp_path):
        root = tmp_path / "p1"
        write_file(root, "Users/alice/AppData/Local/Google/Chrome/User Data/Default/Cache/Cache_Data/index", b"x")

        class FailingFS(PartitionFS):
            def search_error(self, pattern: str):
                return OSError("bad sector") if "/Profile */Cache/Cache_Data" in pattern else None

        callbacks = mock_callbacks()

        found = discover_cache_directories(FailingFS(root, 1), ["chrome"], callbacks)

        # Found by the patterns that were searched (the extractor drops the repeats)
        assert {folder["path"] for folder in found} == {
            "Users/alice/AppData/Local/Google/Chrome/User Data/Default/Cache/Cache_Data"
        }
        lines = log_lines(callbacks)
        summary = [line for line in lines if line.startswith("Google Chrome: ") and "patterns searched, " in line]
        assert len(summary) == 1 and " could not be searched" in summary[0]
        # The patterns that failed have one line with the error (#232)
        assert len([line for line in lines if "bad sector" in line]) == 1
