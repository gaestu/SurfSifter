"""Chromium Cache and Chromium Extensions: a folder path is not a pattern.

Both extractors search a partition with glob patterns. Part of such a pattern
is a path that was read from the evidence: the embedded Chromium root from the
file list, or a folder that an earlier pattern found. ``*``, ``?`` and ``[``
in a folder name of that path were read as wildcards:

- a root ``Data/App*/User Data`` took the cache, the extensions and the
  Preferences of ``Data/AppX/User Data`` as well;
- a root in a folder ``App [beta]`` (a name every file system allows) was not
  found at all, because ``[beta]`` was read as "one of these letters".

The path now stands for itself. The wildcards of the pattern part
(``Profile */Cache``) work as before.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from extractors.browser.chromium._patterns import get_patterns, get_patterns_for_root
from extractors.browser.chromium.cache._discovery import (
    cache_storage_origin_patterns,
    discover_cache_directories,
    discover_cache_storage_directories,
    scan_cache_pattern,
)
from extractors.browser.chromium.extensions._discovery import discover_extensions
from extractors.browser.chromium.extensions._preferences import parse_browser_preferences
from tests.fixtures.file_list_discovery import PartitionFS, EWF_PATHS, mock_callbacks, write_file
from tests.fixtures.tsk_stand_in import tsk_fs

EXTENSION_ID = "abcdefghijklmnopabcdefghijklmnop"

# The folder of an embedded application whose name holds a wildcard
# character, and a neighbour that the name matches when read as a pattern
NAMES = [
    ("App*", "AppX"),
    ("App?", "AppX"),
    ("App[XY]", "AppX"),
    ("App [beta]", "App b"),
    ("App[!X]", "AppY"),
    ("App**", "AppXY"),
]


def cache_files(root: str) -> list[str]:
    return [
        f"{root}/Default/Cache/Cache_Data/index",
        f"{root}/Default/Cache/Cache_Data/f_000001",
        f"{root}/Profile 1/Cache/Cache_Data/index",
    ]


def manifest_file(root: str) -> str:
    return f"{root}/Default/Extensions/{EXTENSION_ID}/1.0_0/manifest.json"


def preferences_files(root: str) -> list[str]:
    return [f"{root}/Default/Preferences", f"{root}/Profile 1/Preferences"]


def write_application(base: Path, root: str) -> None:
    """The profile of an embedded application below ``root``."""
    for path in cache_files(root):
        write_file(base, path, b"cache " + path.encode())
    write_file(base, manifest_file(root), json.dumps({
        "name": f"extension of {root}", "version": "1.0", "manifest_version": 3,
    }).encode())
    for path in preferences_files(root):
        write_file(base, path, json.dumps({
            "extensions": {"settings": {EXTENSION_ID: {"state": 1, "location": 1}}},
        }).encode())


def root_of(name: str) -> str:
    return f"Data/{name}/User Data"


@pytest.fixture(params=["directory", "partition", "tsk"])
def kind(request):
    return request.param


@pytest.fixture
def base(tmp_path):
    """The folder that stands for the evidence."""
    folder = tmp_path / "evidence"
    folder.mkdir()
    return folder


@pytest.fixture
def output(tmp_path):
    folder = tmp_path / "output"
    folder.mkdir()
    return folder


def make_fs(kind: str, base: Path):
    if kind == "directory":
        return MountedFS(base)
    if kind == "partition":
        return PartitionFS(base, 2, EWF_PATHS)
    return tsk_fs(base)


def listed(kind: str, root: str) -> str:
    """The root as the file list gives it: with a leading ``/``."""
    return f"/{root}"


def found_cache_files(dirs) -> set[str]:
    return {f["path"] for d in dirs for f in d["files"]}


class TestPatternsForARoot:

    def test_the_root_is_escaped_and_the_pattern_part_is_not(self):
        patterns = get_patterns_for_root("/Data/App [x*]?/User Data", "cache")

        assert "/Data/App [[]x[*]][?]/User Data/Default/Cache/Cache_Data" in patterns
        assert "/Data/App [[]x[*]][?]/User Data/Profile */Cache" in patterns
        assert all(p.startswith("/Data/App [[]x[*]][?]/User Data/") for p in patterns)

    def test_a_root_without_these_characters_is_unchanged(self):
        root = "ProgramData/SomeApp/User Data"

        assert get_patterns_for_root(root, "history", flat_profile=True) == [f"{root}/History"]
        assert get_patterns_for_root(f"{root}\\", "history", flat_profile=True) == [f"{root}/History"]


@pytest.mark.parametrize("name, neighbour", NAMES)
class TestEmbeddedRootWithAWildcardCharacter:
    """Both folders exist; the file list gives the one with the character as the root."""

    def test_cache_takes_the_files_of_the_root_only(self, kind, base, name, neighbour):
        write_application(base, root_of(name))
        write_application(base, root_of(neighbour))
        fs = make_fs(kind, base)

        dirs = discover_cache_directories(
            fs, ["chrome"], mock_callbacks(), embedded_roots=[listed(kind, root_of(name))],
        )

        assert found_cache_files(dirs) == set(cache_files(root_of(name)))
        assert {d["browser"] for d in dirs} == {"chromium_embedded"}

    def test_extensions_takes_the_manifest_of_the_root_only(self, kind, base, name, neighbour):
        write_application(base, root_of(name))
        write_application(base, root_of(neighbour))
        fs = make_fs(kind, base)

        extensions = discover_extensions(
            fs, ["chrome"], mock_callbacks(), embedded_roots=[listed(kind, root_of(name))],
        )

        assert [e["source_path"] for e in extensions] == [manifest_file(root_of(name))]
        assert extensions[0]["name"] == f"extension of {root_of(name)}"
        assert extensions[0]["browser"] == "chromium_embedded"

    def test_extensions_reads_the_preferences_of_the_root_only(self, kind, base, output, name, neighbour):
        write_application(base, root_of(name))
        write_application(base, root_of(neighbour))
        fs = make_fs(kind, base)
        seen: set = set()

        result = parse_browser_preferences(
            fs, "chromium_embedded", output, mock_callbacks(),
            embedded_roots=[listed(kind, root_of(name))], partition_index=2, used_output_names=set(), seen_paths=seen,
        )

        assert {path for _, path in seen} == set(preferences_files(root_of(name)))
        assert len(result["files_parsed"]) == 2

    def test_a_root_that_only_matches_as_a_pattern_gives_nothing(self, kind, base, output, name, neighbour):
        # Only the neighbour exists: the root of the file list names no folder
        write_application(base, root_of(neighbour))
        fs = make_fs(kind, base)
        roots = [listed(kind, root_of(name))]
        seen: set = set()

        assert discover_cache_directories(fs, ["chrome"], mock_callbacks(), embedded_roots=roots) == []
        assert discover_extensions(fs, ["chrome"], mock_callbacks(), embedded_roots=roots) == []
        parse_browser_preferences(
            fs, "chromium_embedded", output, mock_callbacks(),
            embedded_roots=roots, partition_index=2, used_output_names=set(), seen_paths=seen,
        )
        assert seen == set()


class TestRootWithoutWildcardCharacters:
    """Ordinary roots give what they gave before."""

    @pytest.mark.parametrize("leading", ["/", ""], ids=["as-listed", "relative"])
    def test_cache_extensions_and_preferences(self, kind, base, output, leading):
        root = "ProgramData/SomeApp/User Data"
        write_application(base, root)
        fs = make_fs(kind, base)
        roots = [f"{leading}{root}"]
        seen: set = set()

        dirs = discover_cache_directories(fs, ["chrome"], mock_callbacks(), embedded_roots=roots)
        extensions = discover_extensions(fs, ["chrome"], mock_callbacks(), embedded_roots=roots)
        parse_browser_preferences(
            fs, "chromium_embedded", output, mock_callbacks(),
            embedded_roots=roots, partition_index=2, used_output_names=set(), seen_paths=seen,
        )

        assert found_cache_files(dirs) == set(cache_files(root))
        assert [e["source_path"] for e in extensions] == [manifest_file(root)]
        assert {path for _, path in seen} == set(preferences_files(root))


# -- a folder that a pattern found, used in the next pattern ------------------

CHROME_PROFILE = "AppData/Local/Google/Chrome/User Data/Default"

# A user folder with a wildcard character and a second user it matches
USERS = [("a*", "abc"), ("a?c", "abc"), ("a[bc]", "ab"), ("a [b]", "a b")]


def cache_storage_files(user: str) -> list[str]:
    cache = f"Users/{user}/{CHROME_PROFILE}/Service Worker/CacheStorage/0a1b2c/3d4e5f"
    return [f"{cache}/index", f"{cache}/0123456789abcdef_0", f"{cache}/f_000001"]


@pytest.mark.parametrize("user, other_user", USERS)
class TestFolderFoundByAPattern:

    def test_cache_storage_files_are_found_once_under_their_own_user(
        self, kind, base, user, other_user
    ):
        for path in cache_storage_files(user) + cache_storage_files(other_user):
            write_file(base, path, b"x")
        fs = make_fs(kind, base)

        dirs = discover_cache_storage_directories(
            fs, "chrome", cache_storage_origin_patterns(get_patterns("chrome", "cache_storage")),
            mock_callbacks(),
        )

        paths = [f["path"] for d in dirs for f in d["files"]]
        assert sorted(paths) == sorted(cache_storage_files(user) + cache_storage_files(other_user))
        assert len({d["path"] for d in dirs}) == len(dirs)

    def test_the_glob_fallback_of_a_cache_folder_lists_that_folder_only(
        self, kind, base, user, other_user
    ):
        own = f"Users/{user}/{CHROME_PROFILE}/Cache/Cache_Data"
        other = f"Users/{other_user}/{CHROME_PROFILE}/Cache/Cache_Data"
        for folder in (own, other):
            write_file(base, f"{folder}/index", b"x")
            write_file(base, f"{folder}/f_000001", b"x")
        fs = make_fs(kind, base)

        def no_walk(dir_path):
            raise OSError("walk not possible")
        fs.walk_directory = no_walk

        dirs = scan_cache_pattern(
            fs, f"Users/*/{CHROME_PROFILE}/Cache/Cache_Data", "chrome", "disk_cache", mock_callbacks(),
        )

        paths = [f["path"] for d in dirs for f in d["files"]]
        assert sorted(paths) == sorted(
            f"{folder}/{name}" for folder in (own, other) for name in ("index", "f_000001")
        )
