"""Opera and Opera GX in both profile layouts (#210).

Opera keeps the profile in ``Default`` below its root since version 104
(Mozilla bug 1971702) (on Windows; the layout is assumed for macOS, Linux
and Opera GX); before, the files lay directly in the root, and files of that
layout can be left beside ``Default`` after the move. Both layouts
are searched, and a file directly in the root gets the name of the root
folder as its profile, so that the two layouts are two profiles.

The roots are literal here, so that a change of the table is seen.
"""

from __future__ import annotations

import pytest

from extractors.browser.chromium._parsers import (
    detect_browser_from_path,
    extract_profile_from_path,
)
from extractors.browser.chromium._patterns import (
    CHROMIUM_ARTIFACTS,
    CHROMIUM_BROWSERS,
    PROFILE_PATTERNS,
    get_patterns,
    get_root_relative_patterns,
)

# key -> (profile roots, cache roots), as written in _patterns
OPERA_ROOTS = {
    "opera": (
        [
            "Users/*/AppData/Roaming/Opera Software/Opera Stable",
            "Users/*/Library/Application Support/com.operasoftware.Opera",
            "home/*/.config/opera",
        ],
        [
            "Users/*/AppData/Local/Opera Software/Opera Stable",
            "Users/*/Library/Caches/com.operasoftware.Opera",
            "home/*/.cache/opera",
        ],
    ),
    "opera_gx": (
        [
            "Users/*/AppData/Roaming/Opera Software/Opera GX Stable",
            "Users/*/Library/Application Support/com.operasoftware.OperaGX",
            "home/*/.config/opera-gx",
        ],
        [
            "Users/*/AppData/Local/Opera Software/Opera GX Stable",
            "Users/*/Library/Caches/com.operasoftware.OperaGX",
            "home/*/.cache/opera-gx",
        ],
    ),
}

# The profile files of the acceptance criteria, by the extractor that finds them
PROFILE_FILES = {
    "history": ["History"],
    "cookies": ["Cookies", "Network/Cookies"],
    "bookmarks": ["Bookmarks"],
    "autofill": ["Login Data", "Web Data"],
    "permissions": ["Preferences"],
    "sessions": ["Current Session", "Sessions/Session_13300000000000000"],
}
CACHE_FILES = ["Cache/Cache_Data/index"]


def _with_absolute(roots):
    return [variant for root in roots for variant in (root, f"/{root}")]


def _concrete(root: str, user: str = "alice") -> str:
    return root.replace("*", user)


def _root_folder(root: str) -> str:
    return root.rstrip("/").rsplit("/", 1)[-1]


PROFILE_ROOT_CASES = [(key, root) for key, (roots, _cache) in OPERA_ROOTS.items() for root in roots]
ALL_ROOT_CASES = [
    (key, root) for key, (roots, cache_roots) in OPERA_ROOTS.items() for root in roots + cache_roots
]


class TestTable:
    @pytest.mark.parametrize("key", sorted(OPERA_ROOTS))
    def test_roots_and_layout(self, key):
        profile_roots, cache_roots = OPERA_ROOTS[key]
        info = CHROMIUM_BROWSERS[key]
        assert info["profile_roots"] == _with_absolute(profile_roots)
        assert info["cache_roots"] == _with_absolute(cache_roots)
        assert info.get("older_flat_layout") is True
        assert "flat_profile" not in info

    @pytest.mark.parametrize("key", sorted(OPERA_ROOTS))
    @pytest.mark.parametrize("artifact", sorted(CHROMIUM_ARTIFACTS))
    def test_patterns_are_the_flat_ones_and_those_of_default(self, key, artifact):
        """The patterns before #210 (flat layout only) are all still there; the
        new ones are those of Default/Profile * below the same roots."""
        profile_roots, cache_roots = OPERA_ROOTS[key]
        roots = _with_absolute(profile_roots + (cache_roots if artifact == "cache" else []))
        flat_before = {
            f"{root}/{relative}"
            for root in roots
            for relative in get_root_relative_patterns(artifact, flat_profile=True)
        }
        default_layout = {
            f"{root}/{relative}"
            for root in roots
            for relative in get_root_relative_patterns(artifact, flat_profile=False)
        }
        patterns = get_patterns(key, artifact)
        assert len(patterns) == len(set(patterns))
        assert set(patterns) == flat_before | default_layout
        if artifact != "local_state":
            assert f"{profile_roots[0]}/Default/{CHROMIUM_ARTIFACTS[artifact][0]}" in patterns
            assert f"{profile_roots[0]}/{CHROMIUM_ARTIFACTS[artifact][0]}" in patterns
        else:
            # Local State is in the root in both layouts
            assert patterns == [f"{root}/Local State" for root in roots]


# The roots of Opera Beta and Opera Developer (#13), as written in _patterns
OPERA_CHANNEL_ROOTS = {
    "opera_beta": (
        [
            "Users/*/AppData/Roaming/Opera Software/Opera Next",
            "Users/*/Library/Application Support/com.operasoftware.OperaNext",
            "home/*/.config/opera-beta",
        ],
        [
            "Users/*/AppData/Local/Opera Software/Opera Next",
            "Users/*/Library/Caches/com.operasoftware.OperaNext",
        ],
    ),
    "opera_developer": (
        [
            "Users/*/AppData/Roaming/Opera Software/Opera Developer",
            "Users/*/Library/Application Support/com.operasoftware.OperaDeveloper",
            "home/*/.config/opera-developer",
        ],
        [
            "Users/*/AppData/Local/Opera Software/Opera Developer",
            "Users/*/Library/Caches/com.operasoftware.OperaDeveloper",
        ],
    ),
}
FOUR_KEYS_ROOT_CASES = [
    (key, root)
    for key, (roots, cache_roots) in {**OPERA_ROOTS, **OPERA_CHANNEL_ROOTS}.items()
    for root in roots + cache_roots
]


class TestDetection:
    """A root of one Opera key is the start of, or holds the text of, a root
    of another ("/.config/opera" in "/.config/opera-gx", "-beta",
    "-developer"; "com.operasoftware.Opera" in "...OperaGX"; "Opera GX" in a
    user folder): a file below a root of each of the four keys is detected
    as that key, but below the Linux cache roots of Opera and Opera GX.

    Before #210 a file below ".config/opera-gx" was detected as Opera, and a
    file of Opera below a user folder "Opera GX" as Opera GX."""

    @pytest.mark.parametrize("key", sorted(OPERA_CHANNEL_ROOTS))
    def test_channel_roots_as_in_the_table(self, key):
        profile_roots, cache_roots = OPERA_CHANNEL_ROOTS[key]
        assert CHROMIUM_BROWSERS[key]["profile_roots"] == _with_absolute(profile_roots)
        assert CHROMIUM_BROWSERS[key]["cache_roots"] == _with_absolute(cache_roots)

    @pytest.mark.parametrize("key, root", FOUR_KEYS_ROOT_CASES)
    @pytest.mark.parametrize("layout", ["", "Default", "Profile 1"])
    @pytest.mark.parametrize("user", ["alice", "Default", "opera", "Opera GX", "opera-gx", "Opera Stable"])
    def test_file_below_a_root(self, key, root, layout, user):
        expected = key
        if root in ("home/*/.cache/opera", "home/*/.cache/opera-gx"):
            # The detection before #210, kept: no browser, and Opera GX below
            # a user folder whose name holds "Opera GX" (Chromium Cache takes
            # the browser of these folders from its patterns)
            expected = "opera_gx" if user == "Opera GX" else None
        folder = _concrete(root, user) + (f"/{layout}" if layout else "")
        for name in ("History", "Network/Cookies", "Preferences", "Cache/Cache_Data/f_000001"):
            for path in (f"/{folder}/{name}", f"{folder}/{name}", f"C:\\{folder}\\{name}".replace("/", "\\")):
                assert detect_browser_from_path(path) == expected, path


class TestProfileNames:
    @pytest.mark.parametrize("key, root", ALL_ROOT_CASES)
    @pytest.mark.parametrize("layout", ["", *[p.replace("*", "1") for p in PROFILE_PATTERNS]])
    @pytest.mark.parametrize("user", ["alice", "Default", "opera", "Opera Stable"])
    def test_file_below_the_root(self, key, root, layout, user):
        folder = _concrete(root, user) + (f"/{layout}" if layout else "")
        expected = layout or _root_folder(root)
        for name in ("History", "Network/Cookies", "Cache/Cache_Data/f_000001", "Extensions/abc/1.0/manifest.json"):
            for path in (f"/{folder}/{name}", f"{folder}/{name}", f"C:\\{folder}\\{name}".replace("/", "\\")):
                assert extract_profile_from_path(path) == expected, path

    @pytest.mark.parametrize(
        "path, profile",
        [
            # Name of a flat file: unchanged on Windows; on macOS and Linux the
            # root folder, where it was "Default" before #210 (".config" for
            # the last one), checked on a copy of the code before the change
            ("/Users/a/AppData/Roaming/Opera Software/Opera Stable/History", "Opera Stable"),
            ("/Users/a/AppData/Local/Opera Software/Opera Stable/Cache/Cache_Data/f_000001", "Opera Stable"),
            ("/Users/a/AppData/Roaming/Opera Software/Opera GX Stable/History", "Opera GX Stable"),
            ("/Users/a/Library/Application Support/com.operasoftware.Opera/History", "com.operasoftware.Opera"),
            ("/Users/a/Library/Caches/com.operasoftware.Opera/Cache/Cache_Data/f_000001", "com.operasoftware.Opera"),
            ("/Users/a/Library/Application Support/com.operasoftware.OperaGX/History", "com.operasoftware.OperaGX"),
            ("/home/a/.config/opera/History", "opera"),
            ("/home/a/.cache/opera/Cache/Cache_Data/f_000001", "opera"),
            ("/home/a/.config/opera-gx/History", "opera-gx"),
            ("/home/opera/.config/opera-gx/History", "opera-gx"),
        ],
    )
    def test_flat_names(self, path, profile):
        assert extract_profile_from_path(path) == profile

    @pytest.mark.parametrize(
        "path, profile",
        [
            # Not below a root of Opera: as before #210
            ("/Users/a/Documents/opera/History", "Default"),
            ("/Users/a/AppData/Local/SomeApp/Opera Stable/History", "Opera Stable"),
            ("/home/a/.local/share/opera/History", "Default"),
            ("/Users/a/Downloads/com.operasoftware.Opera/History", "Default"),
            ("/home/opera/.config/google-chrome/Profile 2/History", "Profile 2"),
        ],
    )
    def test_not_below_a_root(self, path, profile):
        assert extract_profile_from_path(path) == profile


def _add(evidence_db, evidence_id, tmp_path, path, partition=1, on_disk=False):
    """A row of the file list; with ``on_disk`` also the file in the folder of
    the partition. Only Chromium Cache reads the folder; the other extractors
    search the file list only, and a smaller folder keeps its scan short."""
    from tests.fixtures.file_list_discovery import add_to_file_list

    add_to_file_list(evidence_db, evidence_id, path, partition)
    if on_disk:
        target = tmp_path / f"p{partition}" / path.lstrip("/")
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"x")


def _profile_files(cases, layouts):
    """(path, extractor, browser, profile) of every profile file of the cases."""
    rows = set()
    for key, root in cases:
        for layout in layouts:
            folder = "/" + _concrete(root) + (f"/{layout}" if layout else "")
            profile = layout or _root_folder(root)
            for extractor, names in PROFILE_FILES.items():
                for name in names:
                    rows.add((f"{folder}/{name}", extractor, key, profile))
    return rows


def _discover(evidence_db, evidence_id, browsers):
    """(path, extractor, browser, profile) of what the extractors find, and the
    number of times each path was reported by each extractor."""
    from extractors.browser.chromium.autofill.extractor import ChromiumAutofillExtractor
    from extractors.browser.chromium.bookmarks.extractor import ChromiumBookmarksExtractor
    from extractors.browser.chromium.cookies.extractor import ChromiumCookiesExtractor
    from extractors.browser.chromium.history.extractor import ChromiumHistoryExtractor
    from extractors.browser.chromium.permissions.extractor import ChromiumPermissionsExtractor
    from extractors.browser.chromium.sessions.extractor import ChromiumSessionsExtractor
    from tests.fixtures.file_list_discovery import mock_callbacks

    callbacks = mock_callbacks()
    found = []
    for name, extractor in (
        ("history", ChromiumHistoryExtractor()),
        ("autofill", ChromiumAutofillExtractor()),
        ("permissions", ChromiumPermissionsExtractor()),
    ):
        result = extractor._discover_files_multi_partition(evidence_db, evidence_id, browsers, callbacks)
        for items in result.values():
            for item in items:
                found.append((item["logical_path"], name, item["browser"], item["profile"]))
    for name, extractor in (("cookies", ChromiumCookiesExtractor()), ("bookmarks", ChromiumBookmarksExtractor())):
        result = extractor._discover_files_multi_partition(evidence_db, evidence_id, browsers, callbacks)
        for items in result.values():
            for path, browser, _match in items:
                found.append((path, name, browser, extract_profile_from_path(path)))
    result, _notes = ChromiumSessionsExtractor()._discover_files_multi_partition(
        evidence_db, evidence_id, browsers, callbacks
    )
    for items in result.values():
        for item in items:
            found.append((item["logical_path"], "sessions", item["browser"], item["profile"]))
    return found


class TestDiscovery:
    @pytest.mark.parametrize("key", sorted(OPERA_ROOTS))
    def test_profile_in_default_is_found_on_every_system(self, key, evidence_db, case_context, tmp_path):
        """A file list with the profile in Default only (Opera 104 and later)."""
        from extractors.browser.chromium._patterns import get_all_browsers

        cases = [(key, root) for root in OPERA_ROOTS[key][0]]
        expected = _profile_files(cases, ["Default"])
        for path, *_rest in expected:
            _add(evidence_db, case_context.evidence_id, tmp_path, path)
        evidence_db.commit()

        for browsers in (get_all_browsers(), [key]):
            found = _discover(evidence_db, case_context.evidence_id, browsers)
            assert len(found) == len(set(found))
            assert set(found) == expected

    def test_flat_layout_only_gives_the_same_files(self, evidence_db, case_context, tmp_path):
        """A file list with the flat layout only (as Opera 100 writes it): the
        same files as before #210, each once."""
        from extractors.browser.chromium._patterns import get_all_browsers

        expected = _profile_files(PROFILE_ROOT_CASES, [""])
        for path, *_rest in expected:
            _add(evidence_db, case_context.evidence_id, tmp_path, path)
        evidence_db.commit()

        found = _discover(evidence_db, case_context.evidence_id, get_all_browsers())
        assert len(found) == len(set(found))
        assert set(found) == expected
        # The Windows files keep the name they had before #210
        assert {
            profile for path, _extractor, _browser, profile in found if "/Opera Software/" in path
        } == {"Opera Stable", "Opera GX Stable"}

    def test_both_layouts_in_one_root_are_two_profiles(self, evidence_db, case_context, tmp_path):
        from extractors.browser.chromium._patterns import get_all_browsers

        expected = _profile_files(PROFILE_ROOT_CASES, ["Default", "Profile 1", ""])
        for path, *_rest in expected:
            _add(evidence_db, case_context.evidence_id, tmp_path, path)
        evidence_db.commit()

        found = _discover(evidence_db, case_context.evidence_id, get_all_browsers())
        assert len(found) == len(set(found))
        assert set(found) == expected
        for key, root in PROFILE_ROOT_CASES:
            folder = "/" + _concrete(root)
            profiles = {
                profile
                for path, extractor, _browser, profile in found
                if extractor == "history" and path.startswith(folder + "/")
            }
            assert profiles == {"Default", "Profile 1", _root_folder(root)}, root


class TestNoFileFoundTwice:
    def test_known_root_and_embedded_search(self, evidence_db, case_context, tmp_path):
        """Both layouts below every root of Opera and Opera GX, with their cache
        folders: no embedded root is found below them, and every file and every
        cache folder is reported once, under one browser and one profile."""
        from extractors.browser.chromium._embedded_discovery import (
            discover_embedded_roots,
            get_embedded_root_paths,
        )
        from extractors.browser.chromium._patterns import get_all_browsers
        from extractors.browser.chromium.cache._discovery import discover_cache_directories
        from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
        from tests.fixtures.file_list_discovery import mock_callbacks
        from tests.fixtures.tsk_stand_in import tsk_fs

        evidence_id = case_context.evidence_id
        layouts = ["Default", "Profile 1", ""]
        expected = _profile_files(PROFILE_ROOT_CASES, layouts)
        for path, *_rest in expected:
            _add(evidence_db, evidence_id, tmp_path, path)
        expected_cache = {}
        for key, root in ALL_ROOT_CASES:
            for layout in layouts:
                folder = "/" + _concrete(root) + (f"/{layout}" if layout else "")
                for name in CACHE_FILES:
                    _add(evidence_db, evidence_id, tmp_path, f"{folder}/{name}", on_disk=True)
                expected_cache[f"{folder}/Cache/Cache_Data"] = (key, layout or _root_folder(root))
        evidence_db.commit()

        assert discover_embedded_roots(evidence_db, evidence_id) == []

        found = _discover(evidence_db, evidence_id, get_all_browsers())
        assert len(found) == len(set(found))
        assert set(found) == expected

        callbacks = mock_callbacks()
        roots = []
        partitions = CacheSimpleExtractor()._discover_cache_partitions(
            evidence_db, evidence_id, get_all_browsers(), embedded_roots_found=roots
        )
        assert partitions == [1]
        assert roots == []
        # The folders are scanned with the two Opera keys only: the patterns of
        # another key cannot match below their roots (no root lies in the root
        # of another key, test_chromium_fork_roots.py), and a scan of the
        # folder with the patterns of all keys takes minutes. The search of
        # PyEwfTskFS (by folder levels) is used: a folder search walks the
        # whole tree once per pattern (#162 added the CacheStorage patterns)
        dirs = discover_cache_directories(
            tsk_fs(tmp_path / "p1"), sorted(OPERA_ROOTS), callbacks,
            embedded_roots=get_embedded_root_paths(roots, partition_index=1),
        )
        reported = {}
        for item in dirs:
            path = "/" + item["path"].lstrip("/")
            reported.setdefault(path, set()).add((item["browser"], item["profile"]))
        assert {path: keys for path, keys in reported.items() if len(keys) > 1} == {}
        assert {
            path: next(iter(keys)) for path, keys in reported.items() if path.endswith("/Cache_Data")
        } == expected_cache
