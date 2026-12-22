"""Every Firefox extractor searches the file list with the central profile roots (#136).

Eight extractors had their own lists of file list path patterns, which
differed from the roots in ``firefox/_patterns.py``: a Firefox profile on
macOS and a Tor Browser bundle in a folder named ``TorBrowser`` were not
found by some of them, and broad patterns such as ``%Firefox%`` found files
outside every profile folder. With only Firefox ESR selected, four
extractors found nothing. Since #162 a run searches every browser of the
family; the profiles must still get the label of their path.
"""
from __future__ import annotations

import sqlite3

import pytest

from extractors._shared.file_list_discovery import _build_discovery_query, discover_from_file_list
from extractors.browser.firefox._patterns import (
    _ROOTS_OF,
    FIREFOX_BROWSERS,
    FIREFOX_FORKS,
    LABEL_ONLY_BROWSERS,
    detect_browser_from_path,
    extract_profile_from_path,
    get_patterns,
    get_profile_root_like_patterns,
    root_tail,
    root_to_like,
)
from tests.fixtures.file_list_discovery import add_to_file_list
from tests.fixtures.firefox_extractor_runs import EXTRACTOR_FILES, found_profiles, run_extractor

# The browsers with folders of their own: Firefox, Tor Browser and the forks (#3)
ROOT_BROWSERS = [browser for browser in FIREFOX_BROWSERS if browser not in LABEL_ONLY_BROWSERS]
PROFILE_NAME = {**dict.fromkeys(ROOT_BROWSERS, "abcd1234.default-release"), "tor": "profile.default"}


def _example(root: str) -> str:
    """A folder of a root pattern, with its wildcards filled in."""
    return root.lstrip("/").replace("tor-browser*", "tor-browser_en-US").replace("*", "alice")


def _roots(browser: str) -> list[str]:
    """The roots of a browser, each once (without the absolute variants)."""
    return list(dict.fromkeys(root.lstrip("/") for root in FIREFOX_BROWSERS[browser]["profile_roots"]))


ROOT_CASES = [(browser, root) for browser in ROOT_BROWSERS for root in _roots(browser)]


def _like(path: str, pattern: str) -> bool:
    conn = sqlite3.connect(":memory:")
    try:
        return bool(conn.execute("SELECT ? LIKE ? ESCAPE '\\'", (path, pattern)).fetchone()[0])
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# The helper
# ---------------------------------------------------------------------------


def test_root_to_like_escapes_the_root_text() -> None:
    assert root_to_like("Users/*/AppData/Roaming/Mozilla/Firefox/Profiles") == (
        "Users/%/AppData/Roaming/Mozilla/Firefox/Profiles"
    )
    assert root_to_like("/home/*/.mozilla/firefox") == "home/%/.mozilla/firefox"
    assert root_to_like("*/TorBrowser_*.app/Data/Browser") == "%/TorBrowser\\_%.app/Data/Browser"
    assert root_to_like("a%b\\c") == "a\\%b\\\\c"


@pytest.mark.parametrize("root", ["Users/?/Firefox", "Users/[ab]/Firefox"])
def test_root_to_like_rejects_other_wildcards(root: str) -> None:
    with pytest.raises(ValueError):
        root_to_like(root)


def test_one_pattern_per_root() -> None:
    patterns = get_profile_root_like_patterns(FIREFOX_BROWSERS)
    roots = [root for browser in ROOT_BROWSERS for root in _roots(browser)]
    assert patterns == [f"%{root_to_like(root_tail(root))}/%" for root in roots]
    assert len(patterns) == len(set(patterns))


def test_firefox_esr_gets_the_roots_of_firefox() -> None:
    assert FIREFOX_BROWSERS["firefox_esr"]["profile_roots"] == []
    assert get_profile_root_like_patterns(["firefox_esr"]) == get_profile_root_like_patterns(["firefox"])
    assert get_patterns("firefox_esr", "sessions") == get_patterns("firefox", "sessions")


def test_label_only_browsers_use_the_roots_of_their_browser() -> None:
    """One table for the search (#136) and for the label of a profile (#142)."""
    assert LABEL_ONLY_BROWSERS == {"firefox_esr": "firefox", "firefox_developer": "firefox"}
    assert _ROOTS_OF is LABEL_ONLY_BROWSERS


@pytest.mark.parametrize("browsers", [[], ["chrome"], ["edge", "safari"]])
def test_no_firefox_family_browser_gives_no_pattern(browsers) -> None:
    assert get_profile_root_like_patterns(browsers) == []


@pytest.mark.parametrize("browser", ROOT_BROWSERS)
def test_every_root_is_plain_ascii(browser: str) -> None:
    """SQLite LIKE ignores the case of ASCII letters only; '?', '[' and '\\'
    would mean something else in a glob than in the LIKE pattern."""
    for root in FIREFOX_BROWSERS[browser]["profile_roots"]:
        assert root.isascii(), root
        assert not set(root) & set("?[\\"), root


@pytest.mark.parametrize("browser,root", ROOT_CASES, ids=[f"{b}:{r}" for b, r in ROOT_CASES])
def test_root_pattern_in_sqlite(browser: str, root: str) -> None:
    """A file below the root matches, with and without a leading '/', below
    another folder and, for a root that starts with '*/', at the top of the
    volume (#195); the root folder itself and a folder whose name only starts
    like the root's last folder do not; '_' is not a wildcard."""
    (pattern,) = {f"%{root_to_like(root_tail(root))}/%"} & set(get_profile_root_like_patterns([browser]))
    folder = _example(root)
    top = _example(root_tail(root))
    for path in (folder, f"/{folder}", f"/Windows.old/{folder}", top, f"/{top}"):
        assert _like(f"{path}/x.default/places.sqlite", pattern), path
        assert _like(f"{path}/places.sqlite", pattern), path
        assert _like(f"{path.upper()}/places.sqlite", pattern), path
    assert not _like(folder, pattern)
    assert not _like(f"{folder}X/x.default/places.sqlite", pattern)
    if "_" in root:
        assert not _like(f"{folder.replace('_', 'X')}/places.sqlite", pattern)


def test_extension_clause_comes_before_the_path_clause() -> None:
    """The path patterns are tested last, on the rows whose file name and
    extension match (a search by extension took seconds with many patterns)."""
    query, params = _build_discovery_query(
        1, ["*.json"], ["%/Firefox/Profiles/%"], [".xpi"], True, None, True,
    )
    assert query.index("file_name LIKE") < query.index("LOWER(extension)") < query.index("file_path LIKE")
    assert params == [1, "%.json", ".xpi", "%/Firefox/Profiles/%"]


def test_extension_search_finds_the_same_rows(evidence_db, case_context) -> None:
    paths = [
        "/Users/a/AppData/Roaming/Mozilla/Firefox/Profiles/x.default/extensions/one@x.xpi",
        "/Users/a/AppData/Roaming/Mozilla/Firefox/Profiles/x.default/extensions/two@x.XPI",
        "/Users/a/AppData/Roaming/Mozilla/Firefox/Profiles/x.default/extensions.json",
        "/Users/a/Downloads/three@x.xpi",
    ]
    for path in paths:
        add_to_file_list(evidence_db, case_context.evidence_id, path, 1)
    result = discover_from_file_list(
        evidence_db,
        case_context.evidence_id,
        path_patterns=get_profile_root_like_patterns(["firefox"]),
        extension_filter=[".xpi"],
        path_patterns_are_like=True,
    )
    assert sorted(match.file_path for match in result.get_all_matches()) == paths[:2]


# ---------------------------------------------------------------------------
# Every extractor on every root
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("browser,root", ROOT_CASES, ids=[f"{b}:{r}" for b, r in ROOT_CASES])
@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_every_extractor_finds_every_root(
    name, browser, root, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Generated from FIREFOX_BROWSERS: a root added later is searched by every extractor."""
    folder = f"{_example(root)}/{PROFILE_NAME[browser]}"
    manifest = run_extractor(
        name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{folder}/{EXTRACTOR_FILES[name]}"],
    )
    assert manifest["status"] == "ok"
    profile = extract_profile_from_path(f"/{folder}/{EXTRACTOR_FILES[name]}")
    if browser in FIREFOX_FORKS:
        assert profile == PROFILE_NAME[browser]
    assert found_profiles(manifest) == [(browser, profile, folder)]


def _esr_folder(root: str) -> str:
    return f"{_example(root)}/abcd1234.default-esr"


# Firefox roots whose profiles are not labelled firefox_esr by their name:
# detect_browser_from_path() knows ESR profiles below "Profiles" and
# ".mozilla/firefox" only. Firefox Portable has its profile in the root, and
# there is no Firefox ESR for Android.
ESR_NOT_LABELLED = {
    "*/FirefoxPortable*/Data/profile", "*/org.mozilla.firefox*/files", "*/org.mozilla.fenix*/files",
}
ESR_ROOTS = [
    root for root in _roots("firefox")
    if detect_browser_from_path(f"/{_esr_folder(root)}/places.sqlite") == "firefox_esr"
]


def test_esr_profiles_are_labelled_in_every_root_but_the_known_ones() -> None:
    assert set(_roots("firefox")) - set(ESR_ROOTS) == ESR_NOT_LABELLED


@pytest.mark.parametrize("root", ESR_ROOTS)
@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_esr_profiles_are_found_and_labelled_firefox_esr(
    name, root, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Session Restore, Browser Storage, Favicons and Sync Data found nothing
    with only Firefox ESR selected (#136); every run searches all browsers
    since #162, and an ESR profile keeps its label."""
    folder = _esr_folder(root)
    manifest = run_extractor(
        name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
        [f"{folder}/{EXTRACTOR_FILES[name]}"],
    )
    assert manifest["status"] == "ok"
    assert [(label, path) for label, _, path in found_profiles(manifest)] == [("firefox_esr", folder)]


# ---------------------------------------------------------------------------
# Locations found before #136, and places that are not profile locations
# ---------------------------------------------------------------------------

# (profile folder, label with all browsers selected; None: not found)
LOCATIONS = [
    # Windows, macOS, Linux
    ("Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/abcd1234.default-release", "firefox"),
    ("Users/alice/Library/Application Support/Firefox/Profiles/abcd1234.default-release", "firefox"),
    ("home/alice/.mozilla/firefox/abcd1234.default-release", "firefox"),
    # Firefox ESR
    ("Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/esr00001.default-esr", "firefox_esr"),
    ("Users/alice/Library/Application Support/Firefox/Profiles/esr00002.default-esr", "firefox_esr"),
    ("home/alice/.mozilla/firefox/esr00003.default-esr", "firefox_esr"),
    # Tor Browser roots
    ("Users/alice/Desktop/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Users/alice/Downloads/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Users/alice/AppData/Local/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("alice/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("alice/TorBrowser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Applications/Tor Browser.app/Contents/Resources/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Users/alice/Applications/Tor Browser.app/Contents/Resources/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Users/alice/Library/Application Support/TorBrowser-Data/Browser/profile.default", "tor"),
    ("alice/TorBrowser-Data/Browser/profile.default", "tor"),
    ("home/alice/tor-browser_en-US/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("home/alice/.tor-browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Users/alice/Desktop/TorBrowser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("home/amnesia/Persistent/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("home/alice/.local/share/torbrowser/tbb/x86_64/tor-browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Tor Browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    # Below a root
    ("home/alice/snap/firefox/common/.mozilla/firefox/snap0001.default", "firefox"),
    ("home/alice/.var/app/org.mozilla.firefox/.mozilla/firefox/flat0001.default-release", "firefox"),
    ("Windows.old/Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/old00001.default", "firefox"),
    ("export/home/staff/alice/.mozilla/firefox/home0001.default", "firefox"),
    # Found by some extractors before #136, now by all
    ("root/.mozilla/firefox/root0001.default", "firefox"),
    ("var/lib/kiosk/.mozilla/firefox/kios0001.default", "firefox"),
    ("Documents and Settings/alice/Application Data/Mozilla/Firefox/Profiles/xp000001.default", "firefox"),
    (
        "Users/alice/AppData/Local/Packages/Mozilla.Firefox_n80bbvh6b1yt2/LocalCache/Roaming/Mozilla/Firefox/"
        "Profiles/msix0001.default-release",
        "firefox",
    ),
    ("PortableApps/FirefoxPortable/Data/profile", "firefox"),
    ("data/data/org.mozilla.firefox/files/mozilla/andr0001.default", "firefox"),
    ("Users/alice/Library/Mozilla/Firefox/Profiles/mold0001.default", "firefox"),
    ("Users/alice/Desktop/backup/Mozilla/Firefox/Profiles/copy0002.default", "firefox"),
    # Found by some extractors before #136 because of a folder name, kept
    # by a root of their own
    ("home/alice/.config/mozilla/firefox/xdg00001.default-release", "firefox"),
    ("home/alice/.config/mozilla/firefox/xdg00002.default-esr", "firefox_esr"),
    ("home/alice/snap/firefox/common/.config/mozilla/firefox/xdg00003.default", "firefox"),
    ("home/alice/.var/app/org.mozilla.firefox/config/mozilla/firefox/xdg00004.default-release", "firefox"),
    ("PortableApps/FirefoxPortableESR/Data/profile", "firefox"),
    ("data/data/org.mozilla.firefox/files", "firefox"),
    ("data/user/0/org.mozilla.firefox_beta/files/mozilla/andr0002.default", "firefox"),
    ("data/data/org.mozilla.fenix/files/mozilla/andr0003.default", "firefox"),
    ("home/amnesia/.tor-browser/profile.default", "tor"),
    ("data/data/org.torproject.torbrowser_alpha/files", "tor"),
    ("opt/tor-browser/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Users/alice/Desktop/MyTor/Browser/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Volumes/USB/TorBrowser/Data/Browser/profile.default", "tor"),
    ("Users/alice/Desktop/Tor Browser/Data/Browser/profile.default", "tor"),
    ("home/alice/tor-browser_en-US/Data/Browser/profile.default", "tor"),
    ("Applications/TorBrowser.app/Data/Browser/profile.default", "tor"),
    ("data/data/org.torproject.torbrowser/files/mozilla/tora0001.default", "tor"),
    # Firefox forks and Developer Edition (#3)
    ("Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/deve0001.dev-edition-default", "firefox_developer"),
    ("Users/alice/AppData/Roaming/Waterfox/Profiles/wafo0001.default", "waterfox"),
    ("Users/alice/AppData/Roaming/Waterfox/Waterfox/Profiles/wafo0002.default-release", "waterfox"),
    ("home/alice/.var/app/net.waterfox.waterfox/.waterfox/wafo0003.default-release", "waterfox"),
    ("Users/alice/Library/Application Support/LibreWolf/Profiles/liwo0001.default-default", "librewolf"),
    ("home/alice/.config/librewolf/librewolf/liwo0002.default-default", "librewolf"),
    ("home/alice/.floorp/floo0001.default-release", "floorp"),
    ("Users/alice/Desktop/Floorp/data/profile/default", "floorp"),
    ("Users/alice/AppData/Roaming/Mullvad/MullvadBrowser/Profiles/mull0001.default-release", "mullvad"),
    ("home/alice/Downloads/mullvad-browser/Data/mull0002.default-release", "mullvad"),
    ("home/alice/.mullvad/mullvadbrowser/mull0003.default-release", "mullvad"),
    ("Users/alice/AppData/Roaming/Moonchild Productions/Pale Moon/Profiles/pale0001.default", "pale_moon"),
    ("home/alice/.moonchild productions/pale moon/pale0002.default", "pale_moon"),
    ("home/alice/.mozilla/icecat/icec0001.default", "icecat"),
    ("Users/alice/AppData/Roaming/zen/Profiles/zenb0001.Default (release)", "zen"),
    ("home/alice/snap/zen/common/.zen/zenb0002.Default (release)", "zen"),
    # Other programs below a folder named after a fork
    ("Users/floorp-fan/AppData/Roaming/Thunderbird/Profiles/thun0002.default", None),
    ("Users/alice/Desktop/LibreWolf notes/Thunderbird/Profiles/thun0003.default", None),
    ("home/mullvad-browser/ThunderbirdPortable/Data/profile", None),
    # Not a profile location: found by Downloads, Permissions or Cookies
    # before #136 because of a folder name
    ("Users/alice/Desktop/Firefox backup/copy0001.default-release", None),
    ("Data/FirefoxProfiles/cust0001.default", None),
    ("Users/alice/AppData/Roaming/Mozilla/SeaMonkey/Profiles/seam0001.default", None),
    ("home/alice/.mozilla/seamonkey/seam0002.default", None),
    ("Users/firefox/Documents", None),
    ("home/alice/.cache/mozilla/firefox/cach0001.default", None),
    ("Users/alice/Documents/TorBrowser notes", None),
    # Never found
    ("Users/alice/Desktop/backup/copy0003.default-release", None),
    ("Users/alice/AppData/Roaming/Thunderbird/Profiles/thun0001.default", None),
]


@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
def test_every_extractor_finds_the_profile_locations(
    name, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Every location found by one of the extractors before #136 is found by
    all of them; folders that are no profile location are not searched."""
    manifest = run_extractor(
        name, extractor_registry, case_context, evidence_db, tmp_path,
        monkeypatch, [f"{folder}/{EXTRACTOR_FILES[name]}" for folder, _ in LOCATIONS],
    )
    assert manifest["status"] == "ok"
    found = {path: label for label, _, path in found_profiles(manifest)}
    expected = {folder: label for folder, label in LOCATIONS if label}
    assert found == expected
