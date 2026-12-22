"""Profile roots of the Chromium-based browsers added in #13.

Vivaldi, Vivaldi Snapshot, Yandex Browser, Naver Whale, Comodo Dragon, Comet,
Opera Beta and Opera Developer. The roots are literal here, so that a change
of the table is seen. Each file of each root must be detected as its browser
with its profile, and the detection of the browsers that were there before
must not change.
"""

from __future__ import annotations

import pytest

from extractors.browser.chromium._embedded_discovery import _match_known_browser_root
from extractors.browser.chromium._parsers import (
    detect_browser_from_path,
    detect_cache_browser_from_path,
    extract_profile_from_path,
)
from extractors.browser.chromium._patterns import (
    CHROMIUM_BROWSERS,
    PROFILE_PATTERNS,
    EmbeddedRootPaths,
    get_browser_display_name,
    get_patterns,
    is_flat_profile_browser,
)

# key -> (display name, profile roots, cache roots), as written in _patterns
NEW_BROWSERS = {
    "opera_beta": (
        "Opera Beta",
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
        "Opera Developer",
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
    "vivaldi": (
        "Vivaldi",
        [
            "Users/*/AppData/Local/Vivaldi/User Data",
            "Users/*/Library/Application Support/Vivaldi",
            "home/*/.config/vivaldi",
        ],
        [
            "Users/*/Library/Caches/Vivaldi",
            "home/*/.cache/vivaldi",
        ],
    ),
    "vivaldi_snapshot": (
        "Vivaldi Snapshot",
        [
            "Users/*/Library/Application Support/Vivaldi Snapshot",
            "home/*/.config/vivaldi-snapshot",
        ],
        [
            "Users/*/Library/Caches/Vivaldi Snapshot",
            "home/*/.cache/vivaldi-snapshot",
        ],
    ),
    "yandex": (
        "Yandex Browser",
        [
            "Users/*/AppData/Local/Yandex/YandexBrowser/User Data",
            "Users/*/Library/Application Support/Yandex/YandexBrowser",
            "home/*/.config/yandex-browser",
            "home/*/.cache/yandex-browser",
        ],
        [],
    ),
    "naver_whale": (
        "Naver Whale",
        ["Users/*/AppData/Local/Naver/Naver Whale/User Data"],
        [],
    ),
    "comodo_dragon": (
        "Comodo Dragon",
        ["Users/*/AppData/Local/Comodo/Dragon/User Data"],
        [],
    ),
    "comet": (
        "Comet",
        [
            "Users/*/AppData/Local/Comet/User Data",
            "Users/*/AppData/Local/Perplexity/Comet/User Data",
            "Users/*/Library/Application Support/Comet",
        ],
        [
            "Users/*/Library/Caches/Comet",
        ],
    ),
}

OPERA_CHANNELS = ["opera_beta", "opera_developer"]

# What detect_browser_from_path gave for "<root>/Default/History" of each root
# of the browsers that were there before #13. Not every root gives its own key
# (Edge on macOS, the Linux cache roots of Opera and Opera GX): that is the
# detection before #13, kept here so that a change shows. Since #210 the
# Linux profile root of Opera GX gives its own key (before, Opera).
OLD_DETECTION = {
    "chrome": {None: "chrome"},
    "chrome_beta": {None: "chrome_beta"},
    "chrome_dev": {None: "chrome_dev"},
    "chrome_canary": {None: "chrome_canary"},
    "chromium": {None: "chromium"},
    "edge": {
        None: "edge",
        "Users/*/Library/Application Support/Microsoft Edge": None,
        "Users/*/Library/Caches/Microsoft Edge": None,
    },
    "edge_beta": {
        None: "edge_beta",
        "Users/*/Library/Application Support/Microsoft Edge Beta": None,
        "Users/*/Library/Caches/Microsoft Edge Beta": None,
    },
    "edge_dev": {
        None: "edge_dev",
        "Users/*/Library/Application Support/Microsoft Edge Dev": None,
        "Users/*/Library/Caches/Microsoft Edge Dev": None,
    },
    "edge_canary": {
        None: "edge_canary",
        "Users/*/Library/Application Support/Microsoft Edge Canary": None,
        "Users/*/Library/Caches/Microsoft Edge Canary": None,
    },
    "brave": {None: "brave"},
    "brave_beta": {None: "brave_beta"},
    "brave_nightly": {None: "brave_nightly"},
    "opera": {None: "opera", "home/*/.cache/opera": None},
    "opera_gx": {None: "opera_gx", "home/*/.cache/opera-gx": None},
}


def _with_absolute(roots):
    return [variant for root in roots for variant in (root, f"/{root}")]


def _concrete(root: str, user: str = "alice") -> str:
    return root.replace("*", user)


def _new_root_cases():
    for key, (_name, profile_roots, cache_roots) in NEW_BROWSERS.items():
        for root in profile_roots + cache_roots:
            yield key, root


NEW_ROOT_CASES = list(_new_root_cases())


class TestTable:
    def test_new_keys_are_in_the_table(self):
        assert set(NEW_BROWSERS) <= set(CHROMIUM_BROWSERS)

    @pytest.mark.parametrize("key", sorted(NEW_BROWSERS))
    def test_roots_and_display_name(self, key):
        name, profile_roots, cache_roots = NEW_BROWSERS[key]
        info = CHROMIUM_BROWSERS[key]
        assert info["display_name"] == name
        assert get_browser_display_name(key) == name
        assert info["profile_roots"] == _with_absolute(profile_roots)
        assert info.get("cache_roots", []) == _with_absolute(cache_roots)

    @pytest.mark.parametrize("key", sorted(NEW_BROWSERS))
    def test_profile_layout(self, key):
        """None of them is flat only; the Opera channels have the flat layout of
        their versions before the move to Default/ besides Default/."""
        assert is_flat_profile_browser(key) is False
        assert "flat_profile" not in CHROMIUM_BROWSERS[key]
        assert CHROMIUM_BROWSERS[key].get("older_flat_layout", False) is (key in OPERA_CHANNELS)

    @pytest.mark.parametrize("key", sorted(NEW_BROWSERS))
    def test_history_patterns(self, key):
        _name, profile_roots, _cache = NEW_BROWSERS[key]
        expected = []
        for root in _with_absolute(profile_roots):
            expected.extend(f"{root}/{profile}/History" for profile in PROFILE_PATTERNS)
            if key in OPERA_CHANNELS:
                expected.append(f"{root}/History")
        assert get_patterns(key, "history") == expected

    @pytest.mark.parametrize("key", sorted(NEW_BROWSERS))
    def test_cache_patterns_cover_the_cache_roots(self, key):
        _name, profile_roots, cache_roots = NEW_BROWSERS[key]
        patterns = get_patterns(key, "cache")
        for root in _with_absolute(profile_roots + cache_roots):
            assert f"{root}/Default/Cache/Cache_Data" in patterns
            assert (f"{root}/Cache/Cache_Data" in patterns) is (key in OPERA_CHANNELS)

    @pytest.mark.parametrize("key", OPERA_CHANNELS)
    def test_local_state_once_per_root(self, key):
        _name, profile_roots, _cache = NEW_BROWSERS[key]
        assert get_patterns(key, "local_state") == [
            f"{root}/Local State" for root in _with_absolute(profile_roots)
        ]

    def test_no_two_browsers_share_a_root(self):
        """No root, profile root or cache root, is owned by two keys, and no root
        lies inside the root of another browser."""
        owner = {}
        for key, info in CHROMIUM_BROWSERS.items():
            for root in info["profile_roots"] + info.get("cache_roots", []):
                normalized = root.lower().strip("/")
                assert owner.setdefault(normalized, key) == key, (root, owner[normalized], key)
        roots = sorted(owner)
        for root in roots:
            for other in roots:
                if other != root and owner[other] != owner[root]:
                    assert not other.startswith(root + "/"), (root, other)


class TestDetection:
    @pytest.mark.parametrize("key, root", NEW_ROOT_CASES)
    @pytest.mark.parametrize("profile", ["Default", "Profile 2"])
    def test_every_root_detects_its_browser_and_profile(self, key, root, profile):
        for variant in (_concrete(root), f"/{_concrete(root)}"):
            path = f"{variant}/{profile}/History"
            assert detect_browser_from_path(path) == key, path
            assert extract_profile_from_path(path) == profile, path

    @pytest.mark.parametrize("key, root", NEW_ROOT_CASES)
    def test_windows_separators_and_case(self, key, root):
        path = "C:\\" + _concrete(root, "Bob").replace("/", "\\") + "\\Profile 1\\Network\\Cookies"
        assert detect_browser_from_path(path) == key
        assert detect_browser_from_path(path.upper()) == key
        assert extract_profile_from_path(path) == "Profile 1"

    @pytest.mark.parametrize("key, root", NEW_ROOT_CASES)
    def test_cache_file_of_every_root(self, key, root):
        path = f"/{_concrete(root)}/Default/Cache/Cache_Data/f_000001"
        assert detect_browser_from_path(path) == key
        assert extract_profile_from_path(path) == "Default"

    @pytest.mark.parametrize("key, root", NEW_ROOT_CASES)
    def test_known_browser_before_embedded_root(self, key, root):
        """A file of a new root is its browser, also when an embedded root covers it."""
        concrete = _concrete(root)
        roots = EmbeddedRootPaths([concrete])
        assert detect_browser_from_path(f"{concrete}/Default/History", embedded_roots=roots) == key

    @pytest.mark.parametrize("key, root", NEW_ROOT_CASES)
    def test_root_is_not_taken_for_an_embedded_root(self, key, root):
        """Embedded discovery leaves a known root to the browser patterns."""
        assert _match_known_browser_root(f"/{_concrete(root)}")
        assert _match_known_browser_root(f"/{_concrete(root)}/Default")

    @pytest.mark.parametrize("key", sorted(OLD_DETECTION))
    def test_detection_of_the_browsers_before_unchanged(self, key):
        expected = OLD_DETECTION[key]
        info = CHROMIUM_BROWSERS[key]
        for root in info["profile_roots"] + info.get("cache_roots", []):
            plain = root.lstrip("/")
            want = expected.get(plain, expected[None])
            assert detect_browser_from_path(f"{_concrete(root)}/Default/History") == want, root

    @pytest.mark.parametrize("key", sorted(CHROMIUM_BROWSERS))
    @pytest.mark.parametrize("user", ["operator", "google-chrome-beta", "microsoft-edge", "Opera GX", "brave-browser"])
    def test_cache_lookup_knows_every_root(self, key, user):
        """Also Edge on macOS and the Linux cache of Opera, which
        ``detect_browser_from_path`` does not know (OLD_DETECTION; #247)."""
        info = CHROMIUM_BROWSERS[key]
        for root in info["profile_roots"] + info.get("cache_roots", []):
            folder = f"{_concrete(root, user)}/Default/Cache/Cache_Data/"
            for path in (folder, folder.lstrip("/"), folder.upper(), folder.replace("/", "\\"), f"{folder}f_1",
                         f"E01://google-chrome.E01/ntfs/{folder}", f"E01:/google-chrome.E01/ntfs/{folder.lstrip('/')}"):
                assert detect_cache_browser_from_path(path) == key, path

    @pytest.mark.parametrize("path", [
        "", "Users/operator/AppData/Local/SomeApp/User Data/Default/Cache/",
        "Users/a/Library/Caches/Microsoft Edge Helper/Default/Cache/", "home/opera/.cache/other/Cache/",
        "Users/operagx/AppData/Local/SomeApp/EBWebView/Default/Cache/",
        "/Documents and Settings/google-chrome/SomeApp/Cache/", "E01://microsoft-edge.E01/ntfs/SomeApp/Cache/",
        "E01:/microsoft-edge.E01/ntfs/SomeApp/Cache/",
    ])
    def test_cache_lookup_without_a_known_folder(self, path):
        assert detect_cache_browser_from_path(path) is None

    @pytest.mark.parametrize("path, key", [
        ("home/a/.var/app/com.opera.Opera/config/opera/Default/Service Worker/CacheStorage/", "opera"),
        ("home/a/.var/app/com.opera.Opera/cache/opera/Default/Cache/", "opera"),
        # A home folder copied without the user
        ("home/.config/google-chrome/Default/Cache/", "chrome"),
        ("Google/Chrome/User Data/Default/Cache/", "chrome"),
    ])
    def test_cache_lookup_of_other_folders(self, path, key):
        assert detect_cache_browser_from_path(path) == key

    @pytest.mark.parametrize(
        "path, expected",
        [
            # Older layouts of the Opera channels: still Opera Beta/Developer
            ("Users/a/AppData/Roaming/Opera Software/Opera Next/History", "opera_beta"),
            ("Users/a/AppData/Roaming/Opera Software/Opera Developer/History", "opera_developer"),
            # Opera and Opera GX keep their keys
            ("Users/a/AppData/Roaming/Opera Software/Opera Stable/Default/History", "opera"),
            ("Users/a/Library/Application Support/com.operasoftware.Opera/History", "opera"),
            ("Users/a/AppData/Roaming/Opera Software/Opera GX Stable/History", "opera_gx"),
            ("home/a/.config/opera/History", "opera"),
            # A "User Data" folder in a folder named Vivaldi elsewhere: not in the
            # patterns, but named Vivaldi by the detection by path
            ("Users/a/Portable/Vivaldi/User Data/Default/History", "vivaldi"),
            # "vivaldi" elsewhere in a path is no longer Vivaldi (at HEAD it was,
            # and the file was dropped)
            ("Users/vivaldi-fan/AppData/Local/SomeApp/User Data/Default/History", None),
            ("Users/a/AppData/Local/Vivaldi-Snapshot/User Data/Default/History", None),
            # Not a root of a browser of #13
            ("home/a/.config/yandex-browser-beta/Default/History", None),
            ("Users/a/Library/Application Support/Naver/Whale/Default/History", None),
            ("Users/a/Documents/comet/History", None),
        ],
    )
    def test_neighbours(self, path, expected):
        assert detect_browser_from_path(path) == expected

    def test_vivaldi_named_user_folder_with_embedded_root(self):
        """At HEAD the file of an embedded root below a folder named like Vivaldi was dropped as Vivaldi."""
        root = "Users/vivaldi-fan/AppData/Local/SomeApp/User Data"
        roots = EmbeddedRootPaths([root])
        assert detect_browser_from_path(f"{root}/Default/History", embedded_roots=roots) == "chromium_embedded"

    @pytest.mark.parametrize(
        "path, profile",
        [
            # Profile names of a flat file of Opera and Opera GX: unchanged
            # by #13; since #210 the name of the root folder on every system
            # (before #210 "Default" on macOS and Linux)
            ("Users/a/AppData/Roaming/Opera Software/Opera Stable/History", "Opera Stable"),
            ("Users/a/AppData/Roaming/Opera Software/Opera GX Stable/History", "Opera GX Stable"),
            ("Users/a/Library/Application Support/com.operasoftware.Opera/History", "com.operasoftware.Opera"),
            ("home/a/.config/opera/History", "opera"),
        ],
    )
    def test_profile_names_of_opera(self, path, profile):
        assert extract_profile_from_path(path) == profile


# Folder names that a looser check of the chain matches: as a user folder
# (one level) and as folders above the root
LOOSE_USER_FOLDERS = [
    "vivaldi-fan", "chromium", "google-chrome", "microsoft-edge", "brave-browser",
    "Opera GX", "operagx",
]
LOOSE_PREFIXES = [
    "Google/Chrome", "Microsoft/Edge", "BraveSoftware/Brave-Browser", "Opera Software",
    ".config/opera", ".config/chromium", "Chromium", "vivaldi",
]
# Folder names that the checks of #13 match, as user folders of the older roots
NEW_USER_FOLDERS = ["opera-beta", "opera-developer", "vivaldi", "vivaldi-snapshot", "yandex-browser", "Comet"]


class TestLooserChecksDoNotTakeNewKeys:
    """A file of a new root is its browser, whatever folder above the root has a name
    that an older check of the chain matches."""

    @pytest.mark.parametrize("key, root", NEW_ROOT_CASES)
    @pytest.mark.parametrize("user", LOOSE_USER_FOLDERS)
    def test_user_folder(self, key, root, user):
        assert detect_browser_from_path(f"{_concrete(root, user)}/Default/History") == key

    @pytest.mark.parametrize("key, root", NEW_ROOT_CASES)
    @pytest.mark.parametrize("prefix", LOOSE_PREFIXES)
    def test_folders_above_the_root(self, key, root, prefix):
        assert detect_browser_from_path(f"/{prefix}/{_concrete(root)}/Default/History") == key

    @pytest.mark.parametrize("key", sorted(OLD_DETECTION))
    @pytest.mark.parametrize("user", NEW_USER_FOLDERS)
    def test_older_roots_below_user_folders_named_like_new_ones(self, key, user):
        expected = OLD_DETECTION[key]
        info = CHROMIUM_BROWSERS[key]
        for root in info["profile_roots"] + info.get("cache_roots", []):
            want = expected.get(root.lstrip("/"), expected[None])
            assert detect_browser_from_path(f"{_concrete(root, user)}/Default/History") == want, root


def _root_folder(root: str) -> str:
    return root.rstrip("/").rsplit("/", 1)[-1]


class TestOperaChannelLayouts:
    """Opera Beta and Developer: Default/Profile * since the move reported on the
    Opera forum, and the flat layout of the versions before, in every profile
    and cache root."""

    CASES = [
        (key, root)
        for key in OPERA_CHANNELS
        for root in NEW_BROWSERS[key][1] + NEW_BROWSERS[key][2]
    ]

    @pytest.mark.parametrize("key, root", CASES)
    @pytest.mark.parametrize("layout", ["Default", "Profile 1", ""])
    def test_detected_with_profile(self, key, root, layout):
        folder = _concrete(root) + (f"/{layout}" if layout else "")
        expected_profile = layout or _root_folder(root)
        for name in ("History", "Network/Cookies", "Cache/Cache_Data/f_000001"):
            path = f"/{folder}/{name}"
            assert detect_browser_from_path(path) == key, path
            assert extract_profile_from_path(path) == expected_profile, path

    @pytest.mark.parametrize("key, root", CASES)
    def test_patterns_of_both_layouts(self, key, root):
        patterns = get_patterns(key, "cache")
        assert f"{root}/Default/Cache/Cache_Data" in patterns
        assert f"{root}/Cache/Cache_Data" in patterns
        if root in NEW_BROWSERS[key][1]:
            history = get_patterns(key, "history")
            assert f"{root}/Default/History" in history
            assert f"{root}/Profile */History" in history
            assert f"{root}/History" in history

    @pytest.mark.parametrize("key, root", CASES)
    def test_favicons_profile(self, key, root):
        """The favicons wrapper names a flat file of a channel by its root folder, not "Default"."""
        from extractors.browser.chromium.favicons.extractor import ChromiumFaviconsExtractor

        extractor = ChromiumFaviconsExtractor()
        assert extractor._extract_profile(f"/{_concrete(root)}/Favicons", key) == _root_folder(root)
        assert extractor._extract_profile(f"/{_concrete(root)}/Default/Favicons", key) == "Default"


# The Linux root folders that extract_profile_from_path knows from before #13,
# and "Default" (a Windows user folder): as user folders above a root of an
# Opera channel they must not decide the profile
LINUX_ROOT_NAMES = [
    "google-chrome", "google-chrome-beta", "google-chrome-unstable", "google-chrome-canary",
    "microsoft-edge", "microsoft-edge-beta", "microsoft-edge-dev", "microsoft-edge-canary",
    "chromium", "brave-browser", "brave-browser-beta", "brave-browser-nightly", "opera", "opera-gx",
]

# extract_profile_from_path at HEAD (before #13) for paths that are not below a
# root of Opera Beta or Developer but have a folder named like one; checked on
# a copy of HEAD. They must give the same now.
PROFILE_AT_HEAD = {
    "/Users/a/Documents/opera-beta/CefApp/History": "Default",
    "/Users/a/AppData/Local/Opera Next Tools/Opera Next/cef/Cookies": "Default",
    "/Users/a/AppData/Local/Programs/Opera Developer/resources/cef/History": "Default",
    "/Program Files/Opera Developer/cef/History": "Default",
    "/Users/a/AppData/Local/SomeApp/opera-developer/Cache/Cache_Data/f_000001": "Default",
    "/Users/opera-beta/AppData/Local/SomeApp/User Data/Default/History": "Default",
    "/Users/opera-beta/AppData/Local/SomeCef/History": "Default",
    "/home/opera-developer/.local/share/someapp/History": "Default",
    "/Users/Opera Next/AppData/Local/Google/Chrome/User Data/Profile 2/History": "Profile 2",
    "/Users/a/AppData/Roaming/Opera Software/Opera GX Stable/opera-beta/History": "Opera GX Stable",
    "/Users/com.operasoftware.OperaNext/Documents/app/History": "Default",
    "/Users/a/Downloads/com.operasoftware.OperaDeveloper/History": "Default",
    "/home/a/opera-beta/History": "Default",
    "/home/a/.local/opera-developer/Network/Cookies": "Default",
    "/Users/a/AppData/Local/Opera Next/User Data/Default/History": "Default",
    "/Users/a/AppData/Roaming/Opera Next/History": "Default",
    "/Users/a/Library/Opera Developer/History": "Default",
    "/home/chromium/.config/opera-beta": ".config",
    "/Users/a/AppData/Roaming/Opera Software/Opera Next": None,
    "/Users/a/AppData/Roaming/Opera Software/Opera Stable/History": "Opera Stable",
    # Below a root of Opera or Opera GX, whose flat files are named by their
    # root folder since #210 (test_opera_default_layout.py):
    # "/Users/a/Library/Application Support/com.operasoftware.Opera/History",
    # "/home/a/.config/opera/History" and "/home/opera/.config/opera-gx/History"
}


class TestOperaChannelProfileNames:
    """The profile name of a file of Opera Beta or Developer comes from the root it
    lies under, before any other rule; a folder of that name elsewhere changes nothing."""

    CASES = TestOperaChannelLayouts.CASES

    @pytest.mark.parametrize("key, root", CASES)
    @pytest.mark.parametrize("user", ["alice", "Default", "Profile 3", *LINUX_ROOT_NAMES])
    @pytest.mark.parametrize("layout", ["", "Default", "Profile 1", "Guest Profile", "System Profile"])
    def test_below_the_root(self, key, root, user, layout):
        folder = _concrete(root, user) + (f"/{layout}" if layout else "")
        expected = layout or _root_folder(root)
        for name in ("History", "Network/Cookies", "Cache/Cache_Data/f_000001"):
            for path in (f"/{folder}/{name}", f"C:\\{folder}\\{name}".replace("/", "\\")):
                assert extract_profile_from_path(path) == expected, path
                assert detect_browser_from_path(path) == key, path

    @pytest.mark.parametrize("path", sorted(PROFILE_AT_HEAD))
    def test_not_below_a_root_as_at_head(self, path):
        assert extract_profile_from_path(path) == PROFILE_AT_HEAD[path]


class TestHistoryDiscovery:
    """Chromium History finds the History files of the new browsers in the file list."""

    PROFILES = [
        ("/Users/alice/AppData/Local/Vivaldi/User Data/Default", "vivaldi", "Default"),
        ("/home/bob/.config/yandex-browser/Profile 1", "yandex", "Profile 1"),
        ("/Users/carol/Library/Application Support/com.operasoftware.OperaNext/Default", "opera_beta", "Default"),
        ("/Users/dave/AppData/Local/Perplexity/Comet/User Data/Default", "comet", "Default"),
        ("/Users/erin/AppData/Local/Naver/Naver Whale/User Data/Profile 3", "naver_whale", "Profile 3"),
        # Opera Developer after the move to Default/: the profile in Default
        # and the left-over files of the flat layout in the same tree
        ("/Users/frank/AppData/Roaming/Opera Software/Opera Developer/Default", "opera_developer", "Default"),
        ("/Users/frank/AppData/Roaming/Opera Software/Opera Developer", "opera_developer", "Opera Developer"),
    ]

    def test_found_with_browser_and_profile(self, evidence_db, case_context):
        from extractors.browser.chromium._patterns import get_all_browsers
        from extractors.browser.chromium.history.extractor import ChromiumHistoryExtractor
        from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks

        for folder, _key, _profile in self.PROFILES:
            # Cookies too: two signals would make the folder an embedded root
            add_to_file_list(evidence_db, case_context.evidence_id, f"{folder}/History", 1)
            add_to_file_list(evidence_db, case_context.evidence_id, f"{folder}/Cookies", 1)
        evidence_db.commit()

        found = ChromiumHistoryExtractor()._discover_files_multi_partition(
            evidence_db, case_context.evidence_id, get_all_browsers(), mock_callbacks()
        )

        got = {
            (item["logical_path"], item["browser"], item["profile"], item["display_name"])
            for item in found.get(1, [])
        }
        assert got == {
            (f"{folder}/History", key, profile, NEW_BROWSERS[key][0])
            for folder, key, profile in self.PROFILES
        }


# What the discovery found at HEAD (before #13) below the roots of the new
# browsers, in the comparison of a copy of HEAD with this change: with a
# History, a Cookies and a cache folder in each of the three layouts (Default,
# Profile 1, files directly in the root), every profile root and every cache
# root was found by History, Cookies and Chromium Cache (all browsers and the
# default selection of the dialog then), as an embedded Chromium root or named Opera; for
# Vivaldi and Vivaldi Snapshot only by Chromium Cache, because History and
# Cookies dropped the files that they named Vivaldi.
LAYOUTS = ["Default", "Profile 1", ""]
# Chromium Cache searches every browser since #162; the default selection of
# the dialog (stable channels) that was compared here too is gone
ARTIFACTS = ("history", "cookies", "cache")
CACHE = ("cache",)
PROFILE_FILES = ("history", "cookies")
FOUND_AT_HEAD = {
    "opera_beta": ARTIFACTS,
    "opera_developer": ARTIFACTS,
    "vivaldi": CACHE,
    "vivaldi_snapshot": CACHE,
    "yandex": ARTIFACTS,
    "naver_whale": ARTIFACTS,
    "comodo_dragon": ARTIFACTS,
    "comet": ARTIFACTS,
}
# Found at HEAD and not now, decided for #13: these stay lost, as the same
# files below the roots of the browsers that were there before are not found
# either. Files directly in a profile root of the standard layout ("User
# Data" and the like) of the keys other than the Opera channels, where
# Chromium writes no profile files; and History and Cookies below a cache
# root (Chromium writes no profile files into a cache folder), with the cache
# folders directly in the cache roots of Vivaldi, Vivaldi Snapshot and Comet.
# Key, root, layout ("" for the files directly in the root) -> artifacts.
LOST_NOW = {
    # Files directly in a profile root
    ("vivaldi", "Users/*/AppData/Local/Vivaldi/User Data", ""): CACHE,
    ("vivaldi", "Users/*/Library/Application Support/Vivaldi", ""): CACHE,
    ("vivaldi", "home/*/.config/vivaldi", ""): CACHE,
    ("vivaldi_snapshot", "Users/*/Library/Application Support/Vivaldi Snapshot", ""): CACHE,
    ("vivaldi_snapshot", "home/*/.config/vivaldi-snapshot", ""): CACHE,
    ("yandex", "Users/*/AppData/Local/Yandex/YandexBrowser/User Data", ""): ARTIFACTS,
    ("yandex", "Users/*/Library/Application Support/Yandex/YandexBrowser", ""): ARTIFACTS,
    ("yandex", "home/*/.config/yandex-browser", ""): ARTIFACTS,
    ("yandex", "home/*/.cache/yandex-browser", ""): ARTIFACTS,
    ("naver_whale", "Users/*/AppData/Local/Naver/Naver Whale/User Data", ""): ARTIFACTS,
    ("comodo_dragon", "Users/*/AppData/Local/Comodo/Dragon/User Data", ""): ARTIFACTS,
    ("comet", "Users/*/AppData/Local/Comet/User Data", ""): ARTIFACTS,
    ("comet", "Users/*/AppData/Local/Perplexity/Comet/User Data", ""): ARTIFACTS,
    ("comet", "Users/*/Library/Application Support/Comet", ""): ARTIFACTS,
    # Below a cache root
    ("opera_beta", "Users/*/AppData/Local/Opera Software/Opera Next", "Default"): PROFILE_FILES,
    ("opera_beta", "Users/*/AppData/Local/Opera Software/Opera Next", "Profile 1"): PROFILE_FILES,
    ("opera_beta", "Users/*/AppData/Local/Opera Software/Opera Next", ""): PROFILE_FILES,
    ("opera_beta", "Users/*/Library/Caches/com.operasoftware.OperaNext", "Default"): PROFILE_FILES,
    ("opera_beta", "Users/*/Library/Caches/com.operasoftware.OperaNext", "Profile 1"): PROFILE_FILES,
    ("opera_beta", "Users/*/Library/Caches/com.operasoftware.OperaNext", ""): PROFILE_FILES,
    ("opera_developer", "Users/*/AppData/Local/Opera Software/Opera Developer", "Default"): PROFILE_FILES,
    ("opera_developer", "Users/*/AppData/Local/Opera Software/Opera Developer", "Profile 1"): PROFILE_FILES,
    ("opera_developer", "Users/*/AppData/Local/Opera Software/Opera Developer", ""): PROFILE_FILES,
    ("opera_developer", "Users/*/Library/Caches/com.operasoftware.OperaDeveloper", "Default"): PROFILE_FILES,
    ("opera_developer", "Users/*/Library/Caches/com.operasoftware.OperaDeveloper", "Profile 1"): PROFILE_FILES,
    ("opera_developer", "Users/*/Library/Caches/com.operasoftware.OperaDeveloper", ""): PROFILE_FILES,
    ("vivaldi", "Users/*/Library/Caches/Vivaldi", ""): CACHE,
    ("vivaldi", "home/*/.cache/vivaldi", ""): CACHE,
    ("vivaldi_snapshot", "Users/*/Library/Caches/Vivaldi Snapshot", ""): CACHE,
    ("vivaldi_snapshot", "home/*/.cache/vivaldi-snapshot", ""): CACHE,
    ("comet", "Users/*/Library/Caches/Comet", "Default"): PROFILE_FILES,
    ("comet", "Users/*/Library/Caches/Comet", "Profile 1"): PROFILE_FILES,
    ("comet", "Users/*/Library/Caches/Comet", ""): ARTIFACTS,
}
CASE_FILES = ("History", "Cookies", "Cache/Cache_Data/index", "Cache/Cache_Data/f_000001")


def _listed_partition_fs(root, partition):
    """A PartitionFS that lists its folder once and matches the patterns as
    MountedFS.iter_paths does: the tree does not change during the test, and
    the cache scans run thousands of patterns."""
    import fnmatch

    from tests.fixtures.file_list_discovery import PartitionFS

    class ListedPartitionFS(PartitionFS):
        def iter_paths(self, glob_pattern):
            self.scanned_patterns.append(glob_pattern)
            if not hasattr(self, "_listed"):
                self._listed = [
                    (rel, rel.split("/"))
                    for rel in (path.relative_to(self.mount_point).as_posix() for path in self.mount_point.rglob("*"))
                ]
            relative_pattern = glob_pattern.lstrip("/")
            if "/" in glob_pattern and "**" not in glob_pattern:
                levels = [level for level in relative_pattern.split("/") if level]
                for rel, names in self._listed:
                    if len(names) == len(levels) and all(
                        fnmatch.fnmatch(name, level) for name, level in zip(names, levels)
                    ):
                        yield rel
            else:
                for rel, _names in self._listed:
                    if fnmatch.fnmatch(rel, relative_pattern):
                        yield rel

    return ListedPartitionFS(root, partition)


def _add_case_files(evidence_db, evidence_id, tmp_path, folder, partition):
    from tests.fixtures.file_list_discovery import add_to_file_list

    for name in CASE_FILES:
        add_to_file_list(evidence_db, evidence_id, f"{folder}/{name}", partition)
        path = tmp_path / f"p{partition}" / folder.lstrip("/") / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")


class TestNothingFoundAtHeadIsLost:
    def test_every_layout_of_every_root(self, evidence_db, case_context, tmp_path):
        """Each case on a partition of its own, so that each has its own embedded roots."""
        from extractors.browser.chromium._embedded_discovery import get_embedded_root_paths
        from extractors.browser.chromium._patterns import get_all_browsers
        from extractors.browser.chromium.cache._discovery import discover_cache_directories
        from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
        from extractors.browser.chromium.cookies.extractor import ChromiumCookiesExtractor
        from extractors.browser.chromium.history.extractor import ChromiumHistoryExtractor
        from tests.fixtures.file_list_discovery import mock_callbacks

        cases = {}
        for key, (_name, profile_roots, cache_roots) in NEW_BROWSERS.items():
            for root in profile_roots + cache_roots:
                for layout in LAYOUTS:
                    partition = len(cases) + 1
                    folder = "/" + _concrete(root) + (f"/{layout}" if layout else "")
                    cases[partition] = (key, root, layout, folder)
                    _add_case_files(evidence_db, case_context.evidence_id, tmp_path, folder, partition)
        evidence_db.commit()
        evidence_id = case_context.evidence_id
        callbacks = mock_callbacks()
        found = {partition: {} for partition in cases}

        history = ChromiumHistoryExtractor()._discover_files_multi_partition(
            evidence_db, evidence_id, get_all_browsers(), callbacks
        )
        for partition, items in history.items():
            for item in items:
                if item["logical_path"] == cases[partition][3] + "/History":
                    found[partition]["history"] = (item["browser"], item["profile"])
        cookies = ChromiumCookiesExtractor()._discover_files_multi_partition(
            evidence_db, evidence_id, get_all_browsers(), callbacks
        )
        for partition, items in cookies.items():
            for path, browser, _match in items:
                if path == cases[partition][3] + "/Cookies":
                    found[partition]["cookies"] = (browser, extract_profile_from_path(path))
        roots = []
        partitions = CacheSimpleExtractor()._discover_cache_partitions(
            evidence_db, evidence_id, get_all_browsers(), embedded_roots_found=roots
        )
        for partition in partitions:
            # The scan of a partition with only the browser of the case, which
            # also scans the embedded roots: the patterns of the others cannot
            # match below the root of the case (no two browsers share a root;
            # TestDuplicates scans with all of them), and a scan with all of
            # them on each partition takes ten times longer
            key = cases[partition][0]
            dirs = discover_cache_directories(
                _listed_partition_fs(tmp_path / f"p{partition}", partition), [key], callbacks,
                embedded_roots=get_embedded_root_paths(roots, partition_index=partition),
            )
            for item in dirs:
                if item["path"].lstrip("/") == (cases[partition][3] + "/Cache/Cache_Data").lstrip("/"):
                    found[partition]["cache"] = (item["browser"], item["profile"])

        lost = set()
        for partition, (key, root, layout, folder) in cases.items():
            for artifact in FOUND_AT_HEAD[key]:
                if artifact not in found[partition]:
                    lost.add((key, root, layout, artifact))
                    continue
                expected_profile = layout or _root_folder(root)
                assert found[partition][artifact] == (key, expected_profile), (key, root, layout, artifact)

        assert lost == {
            (key, root, layout, artifact)
            for (key, root, layout), artifacts in LOST_NOW.items()
            for artifact in artifacts
        }


class TestDuplicates:
    def test_no_file_reported_twice_with_all_browsers(self, evidence_db, case_context, tmp_path):
        """With all browsers selected, no file and no cache folder below a new
        root is reported under two keys, or as a known browser and as an
        embedded root. One partition per layout, with every root on it."""
        from extractors.browser.chromium._embedded_discovery import get_embedded_root_paths
        from extractors.browser.chromium._patterns import get_all_browsers
        from extractors.browser.chromium.cache._discovery import discover_cache_directories
        from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
        from extractors.browser.chromium.cookies.extractor import ChromiumCookiesExtractor
        from extractors.browser.chromium.history.extractor import ChromiumHistoryExtractor
        from tests.fixtures.file_list_discovery import mock_callbacks

        for partition, layout in enumerate(LAYOUTS, start=1):
            for _key, (_name, profile_roots, cache_roots) in NEW_BROWSERS.items():
                for root in profile_roots + cache_roots:
                    folder = "/" + _concrete(root) + (f"/{layout}" if layout else "")
                    _add_case_files(evidence_db, case_context.evidence_id, tmp_path, folder, partition)
        evidence_db.commit()
        evidence_id = case_context.evidence_id
        callbacks = mock_callbacks()
        browsers = get_all_browsers()
        reported = {}

        history = ChromiumHistoryExtractor()._discover_files_multi_partition(
            evidence_db, evidence_id, browsers, callbacks
        )
        for partition, items in history.items():
            for item in items:
                reported.setdefault((partition, item["logical_path"]), set()).add(item["browser"])
        cookies = ChromiumCookiesExtractor()._discover_files_multi_partition(
            evidence_db, evidence_id, browsers, callbacks
        )
        for partition, items in cookies.items():
            for path, browser, _match in items:
                reported.setdefault((partition, path), set()).add(browser)
        roots = []
        partitions = CacheSimpleExtractor()._discover_cache_partitions(
            evidence_db, evidence_id, browsers, embedded_roots_found=roots
        )
        assert sorted(partitions) == [1, 2, 3]
        for partition in partitions:
            dirs = discover_cache_directories(
                _listed_partition_fs(tmp_path / f"p{partition}", partition), browsers, callbacks,
                embedded_roots=get_embedded_root_paths(roots, partition_index=partition),
            )
            for item in dirs:
                reported.setdefault((partition, "/" + item["path"].lstrip("/")), set()).add(item["browser"])

        assert reported
        twice = {where: keys for where, keys in reported.items() if len(keys) > 1}
        assert twice == {}
