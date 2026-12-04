"""Tests for Chromium shared path parsing helpers."""

import random

import pytest

from extractors.browser.chromium._parsers import (
    detect_browser_from_path,
    extract_profile_from_path,
)
from extractors.browser.chromium._patterns import EmbeddedRootPaths


class TestDetectBrowserFromPath:
    """Browser detection from artifact paths."""

    def test_detects_known_browser_channels(self):
        assert detect_browser_from_path("Users/Alice/AppData/Local/Google/Chrome Beta/User Data/Default/History") == "chrome_beta"
        assert detect_browser_from_path("home/alice/.config/google-chrome-unstable/Default/History") == "chrome_dev"
        assert detect_browser_from_path("Users/Alice/AppData/Local/Microsoft/Edge SxS/User Data/Default/History") == "edge_canary"
        assert detect_browser_from_path("home/alice/.config/BraveSoftware/Brave-Browser-Nightly/Default/History") == "brave_nightly"

    def test_detects_embedded_when_root_hint_is_provided(self):
        roots = ["ProgramData/SomeApp/User Data"]
        path = "ProgramData/SomeApp/User Data/Default/History"
        assert detect_browser_from_path(path, embedded_roots=roots) == "chromium_embedded"

    def test_returns_none_for_unrecognized_without_embedded_context(self):
        assert detect_browser_from_path("ProgramData/UnknownApp/State/history.db") is None


def _old_detect_browser_from_path(path, embedded_roots):
    """detect_browser_from_path before #130: a loop over all roots."""
    known = detect_browser_from_path(path)
    if known or not embedded_roots:
        return known
    path_lower = str(path).lower().replace("\\", "/")
    while "//" in path_lower:
        path_lower = path_lower.replace("//", "/")
    normalized_path = path_lower.strip("/")
    for root in embedded_roots:
        root_norm = str(root).lower().replace("\\", "/").strip("/")
        if not root_norm:
            continue
        if normalized_path == root_norm or normalized_path.startswith(f"{root_norm}/"):
            return "chromium_embedded"
    return None


class _CountingSet(frozenset):
    """Root set that counts the lookups in it."""

    lookups = 0

    def __contains__(self, item):
        type(self).lookups += 1
        return frozenset.__contains__(self, item)


def _count_lookups(roots: EmbeddedRootPaths, path: str) -> int:
    # Counts the set lookups inside contains_path on purpose: what #130
    # requires is that their number does not depend on the number of roots.
    # Tied to the internal set (_roots); adapt this if that changes.
    counting = _CountingSet(roots._roots)
    object.__setattr__(roots, "_roots", counting)
    _CountingSet.lookups = 0
    detect_browser_from_path(path, embedded_roots=roots)
    return _CountingSet.lookups


class TestEmbeddedRootPaths:
    """The browser found with EmbeddedRootPaths is the one of the loop it replaces (#130)."""

    ROOTS = [
        "ProgramData/SomeApp/User Data",
        "\\Users\\Bob\\AppData\\Local\\CefApp\\",
        "/opt/Tool/Profile/",
        "Ünïcode/İnstall/User Data",
        "Straße/ẞig",
        "a//b",
        "",
        "/",
        "\\",
        "ProgramData/Google/Chrome Wrapper",
    ]

    @pytest.mark.parametrize(
        "path",
        [
            "ProgramData/SomeApp/User Data/Default/History",
            "/programdata/someapp/user data/Default/History",
            "ProgramData\\SomeApp\\User Data\\Default\\Cookies",
            "ProgramData//SomeApp///User Data//Default/History",
            "ProgramData/SomeApp/User Data",
            "ProgramData/SomeApp/User Data/",
            "ProgramData/SomeApp/User Data2/Default/History",
            "ProgramData/SomeApp/User/Default/History",
            "ProgramData/SomeApp",
            "Users/Bob/AppData/Local/CefApp/Default/Preferences",
            "USERS/BOB/APPDATA/LOCAL/CEFAPP",
            "/opt/Tool/Profile/Cookies",
            "/opt/Tool/Profiles/Cookies",
            "ünïcode/i̇nstall/user data/Default/History",
            "ÜNÏCODE/İNSTALL/USER DATA/Default/History",
            "STRASSE/SSIG/History",
            "straße/ßig/History",
            "a/b/History",
            "a//b/History",
            "ProgramData/Google/Chrome Wrapper/Default/History",
            "Users/Bob/AppData/Local/Google/Chrome/User Data/Default/History",
            "/",
            "",
        ],
    )
    def test_same_browser_as_the_loop_it_replaces(self, path):
        expected = _old_detect_browser_from_path(path, self.ROOTS)
        assert detect_browser_from_path(path, embedded_roots=self.ROOTS) == expected
        assert detect_browser_from_path(path, embedded_roots=EmbeddedRootPaths(self.ROOTS)) == expected

    def test_examples(self):
        roots = EmbeddedRootPaths(self.ROOTS)
        embedded = "chromium_embedded"
        assert detect_browser_from_path("ProgramData/SomeApp/User Data/Default/History", roots) == embedded
        assert detect_browser_from_path("PROGRAMDATA\\SOMEAPP\\USER DATA", roots) == embedded
        # A folder with the same start is no root
        assert detect_browser_from_path("ProgramData/SomeApp/User Data2/Default/History", roots) is None
        # A known browser takes precedence over a root it is below
        assert detect_browser_from_path("ProgramData/Google/Chrome Wrapper/x/Google/Chrome/History", roots) == "chrome"
        # A root with "//" inside never matches: the path's "//" are collapsed
        assert detect_browser_from_path("a/b/History", roots) is None

    def test_empty_roots_are_dropped(self):
        assert not EmbeddedRootPaths(["", "/", "\\", "//"])
        assert len(EmbeddedRootPaths(["", "App", "/app/", "APP"])) == 1
        assert detect_browser_from_path("x/History", embedded_roots=EmbeddedRootPaths(["", "/"])) is None

    def test_generated_paths_and_roots(self):
        segments = [
            "App", "app", "APP", "User Data", "user data", "User Data2", "Default",
            "Ünï", "İx", "i̇x", "ß", "SS", "ẞ", "a", "a.b", "Google", "Chrome", " ",
        ]
        separators = ["/", "/", "/", "\\", "//"]
        rng = random.Random(130)

        def text(max_parts):
            parts = [rng.choice(segments) for _ in range(rng.randint(0, max_parts))]
            joined = ""
            for index, part in enumerate(parts):
                if index:
                    joined += rng.choice(separators)
                joined += part
            return rng.choice(["", "/", "\\"]) + joined + rng.choice(["", "", "/", "\\"])

        for _ in range(300):
            roots = [text(4) for _ in range(rng.randint(0, 6))]
            indexed = EmbeddedRootPaths(roots)
            for _ in range(20):
                if roots and rng.random() < 0.6:
                    path = rng.choice(roots) + rng.choice(separators + [""]) + text(3)
                else:
                    path = text(6)
                expected = _old_detect_browser_from_path(path, roots)
                assert detect_browser_from_path(path, embedded_roots=roots) == expected, (path, roots)
                assert detect_browser_from_path(path, embedded_roots=indexed) == expected, (path, roots)

    @pytest.mark.parametrize("found", [True, False])
    def test_lookups_do_not_grow_with_the_roots(self, found):
        app = "5" if found else "x"
        path = f"/ProgramData/App{app}/User Data/Default/Sessions/Session_1"
        counts = []
        for count in (10, 10_000):
            roots = EmbeddedRootPaths(f"/ProgramData/App{index}/User Data" for index in range(count))
            assert len(roots) == count
            counts.append(_count_lookups(roots, path))
        assert counts[0] == counts[1]
        # At most one lookup per folder level of the path, plus the path itself
        assert counts[0] <= path.strip("/").count("/") + 1
        expected = "chromium_embedded" if found else None
        assert detect_browser_from_path(path, embedded_roots=roots) == expected


class TestExtractProfileFromPath:
    """Profile extraction across platform layouts."""

    def test_standard_user_data_profile(self):
        path = "Users/john/AppData/Local/Google/Chrome/User Data/Profile 2/History"
        assert extract_profile_from_path(path) == "Profile 2"

    def test_linux_profile_layout(self):
        path = "home/john/.config/google-chrome/Default/History"
        assert extract_profile_from_path(path) == "Default"

    def test_opera_profile_layout(self):
        path = "Users/john/AppData/Roaming/Opera Software/Opera Stable/History"
        assert extract_profile_from_path(path) == "Opera Stable"

    def test_flat_embedded_layout_defaults_profile(self):
        path = "ProgramData/SomeApp/User Data/History"
        assert extract_profile_from_path(path) == "Default"

    def test_unknown_non_artifact_path_returns_none(self):
        assert extract_profile_from_path("tmp/random/file.txt") is None
