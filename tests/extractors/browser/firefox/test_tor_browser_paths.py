"""Tor Browser is recognised by the folders of its installation (issue #98).

Two faults: a Firefox profile was labelled Tor Browser when its path had
``tor-browser``, ``tor browser`` or ``torbrowser`` anywhere, for example in the
user name, and Tor Browser for macOS was not found when its data is outside
the application bundle (``TorBrowser-Data``).
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import List, Tuple

import pytest

from extractors.browser.firefox._patterns import (
    FIREFOX_BROWSERS,
    detect_browser_from_path,
    extract_profile_from_path,
    get_all_patterns,
    is_tor_browser_path,
)
from extractors.browser.firefox.tor_state._patterns import TOR_DATA_ROOTS
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

FIREFOX_WINDOWS = "AppData/Roaming/Mozilla/Firefox/Profiles/x.default-release/places.sqlite"

# Paths that are not Tor Browser, although "tor-browser", "tor browser" or
# "torbrowser" occurs in them
NOT_TOR = [
    # The two paths of the issue
    f"/Users/victor-browser/{FIREFOX_WINDOWS}",
    "/home/mentor-browser/.mozilla/firefox/x.default/cookies.sqlite",
    # The folder of the user, even when it is named like a Tor Browser folder
    f"/Users/tor-browser/{FIREFOX_WINDOWS}",
    f"Users/Tor Browser/{FIREFOX_WINDOWS}",
    f"/Users/TorBrowser/{FIREFOX_WINDOWS}",
    "/home/tor-browser_en-US/.mozilla/firefox/x.default/places.sqlite",
    "/home/.tor-browser/.mozilla/firefox/x.default/places.sqlite",
    "/Documents and Settings/torbrowser/Application Data/Mozilla/Firefox/Profiles/x.default/places.sqlite",
    "/Users/TorBrowser-Data/Library/Application Support/Firefox/Profiles/x.default/places.sqlite",
    "/home/org.torproject.torbrowser/.mozilla/firefox/x.default/places.sqlite",
    # A part of a longer folder name
    "/Users/alice/Desktop/mentor-browser/notes/places.sqlite",
    "/Users/alice/Desktop/not a tor browser/places.sqlite",
    "/data/mytorbrowser/places.sqlite",
    "/data/TorBrowser-Database/places.sqlite",
    "/data/TorBrowserBackup/places.sqlite",
    "/data/my.org.torproject.torbrowser/places.sqlite",
    # Inside a Firefox profile: named by the profile's content
    "/Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/x.default/extensions/tor-browser-helper@example.org.xpi",
    "/home/alice/.mozilla/firefox/x.default/storage/default/tor-browser/ls/data.sqlite",
    "/Users/alice/Library/Application Support/Firefox/Profiles/x.default/TorBrowser/prefs.js",
    "/Users/alice/Library/Caches/Firefox/Profiles/x.default/cache2/entries/torbrowser",
    "/home/alice/.cache/mozilla/firefox/x.default/Tor Browser/index",
]

# Tor Browser paths that no profile root has in this form
TOR = [
    # macOS, data outside the application bundle
    "/Users/alice/Library/Application Support/TorBrowser-Data/Browser/abc.default/places.sqlite",
    "Users/alice/Library/Application Support/TorBrowser-Data/Browser/abc.default/places.sqlite",
    "/Users/alice/Desktop/Tools/TorBrowser-Data/Browser/abc.default/cookies.sqlite",
    "/Users/alice/Library/Application Support/TorBrowser-Data/Tor/torrc",
    # Case and separators
    "USERS/ALICE/DESKTOP/TOR BROWSER/BROWSER/TORBROWSER/DATA/BROWSER/PROFILE.DEFAULT/PLACES.SQLITE",
    "Users\\alice\\Desktop\\Tor Browser\\Browser\\TorBrowser\\Data\\Browser\\profile.default\\places.sqlite",
    # A user whose name is a Tor Browser folder name, with Tor Browser
    "/home/tor-browser/tor-browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    "/Users/mentor-browser/Desktop/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    # Bundle folders with a version or language
    "/home/alice/tor-browser_en-US/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    "/home/alice/Downloads/tor-browser-linux-x86_64-13.0/tor-browser/Browser/TorBrowser/Data/Browser/profile.default/prefs.js",
    "/opt/tor-browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    "/Volumes/USB/TorBrowser/Data/Browser/profile.default/places.sqlite",
    # Tails
    "/home/amnesia/Persistent/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    # The layout of Tor Browser counts wherever it is: below a folder named
    # like a Firefox location, or below a folder named "home" or "Users"
    "D:/Mozilla/Firefox/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    "Users/alice/AppData/Roaming/Mozilla/Firefox/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    "Users/alice/Firefox/Profiles/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite",
    "home/alice/.mozilla/firefox/tor-browser/Browser/TorBrowser/Data/Tor/torrc",
    "Volumes/Stick/home/TorBrowser-Data/Browser/profile.default/places.sqlite",
    "Volumes/Stick/home/TorBrowser-Data/Tor/torrc",
    "Users/alice/Desktop/Users/TorBrowser-Data/Browser/profile.default/places.sqlite",
    "/Users/TorBrowser/Data/Browser/profile.default/places.sqlite",
    # Old macOS bundles, without the bundle layout
    "/Users/alice/Desktop/TorBrowser_en-US.app/Data/Browser/profile.default/places.sqlite",
    "/Applications/TorBrowser.app/Data/Browser/profile.default/places.sqlite",
    # Android
    "/data/data/org.torproject.torbrowser/files/mozilla/abc.default/permissions.sqlite",
    "/data/data/org.torproject.torbrowser_alpha/files/mozilla/abc.default/places.sqlite",
]


def _root_example(root: str) -> str:
    """A path below a root pattern, with its wildcards filled in."""
    return root.replace("tor-browser*", "tor-browser_en-US").replace("*", "alice")


@pytest.mark.parametrize("path", NOT_TOR)
def test_tor_name_outside_the_installation_is_not_tor_browser(path: str) -> None:
    assert not is_tor_browser_path(path)
    assert detect_browser_from_path(path) == "firefox"


@pytest.mark.parametrize("path", TOR)
def test_tor_browser_folders_are_tor_browser(path: str) -> None:
    assert is_tor_browser_path(path)
    assert detect_browser_from_path(path) == "tor"


@pytest.mark.parametrize("root", FIREFOX_BROWSERS["tor"]["profile_roots"])
def test_every_tor_profile_root_is_labelled_tor(root: str) -> None:
    path = f"{_root_example(root)}/profile.default/places.sqlite"
    assert detect_browser_from_path(path) == "tor"
    assert extract_profile_from_path(path) == "profile.default"


@pytest.mark.parametrize("root", TOR_DATA_ROOTS)
def test_every_tor_data_root_is_a_tor_browser_path(root: str) -> None:
    assert is_tor_browser_path(f"{_root_example(root)}/torrc")


@pytest.mark.parametrize("user", ["alice", "tor-browser", "mentor-browser", "Tor Browser", "TorBrowser-Data"])
def test_no_firefox_root_is_a_tor_browser_path(user: str) -> None:
    info = FIREFOX_BROWSERS["firefox"]
    for root in [*info["profile_roots"], *info["cache_roots"]]:
        path = f"{root.replace('*', user)}/x.default/places.sqlite"
        assert not is_tor_browser_path(path), path
        assert detect_browser_from_path(path) == "firefox", path


def test_esr_profile_of_a_user_named_like_tor_browser_is_esr() -> None:
    path = "/Users/tor-browser/AppData/Roaming/Mozilla/Firefox/Profiles/abc.default-esr/places.sqlite"
    assert detect_browser_from_path(path) == "firefox_esr"


def test_macos_data_folder_is_in_the_patterns() -> None:
    roots = FIREFOX_BROWSERS["tor"]["profile_roots"]
    for root in (
        "Users/*/Library/Application Support/TorBrowser-Data/Browser",
        "/Users/*/Library/Application Support/TorBrowser-Data/Browser",
        "*/TorBrowser-Data/Browser",
    ):
        assert root in roots
    assert (
        "Users/*/Library/Application Support/TorBrowser-Data/Browser/*/SiteSecurityServiceState.txt"
        in get_all_patterns("transport_security")
    )
    assert "Users/*/Library/Application Support/TorBrowser-Data/Tor" in TOR_DATA_ROOTS
    assert "*/TorBrowser-Data/Tor" in TOR_DATA_ROOTS


@pytest.mark.parametrize(
    "path",
    [
        "/Users/alice/Library/Application Support/TorBrowser-Data/Browser/abc123.default/places.sqlite",
        "Users/alice/Desktop/Tools/TorBrowser-Data/Browser/abc123.default/sessionstore-backups/recovery.jsonlz4",
    ],
)
def test_profile_name_below_the_macos_data_folder(path: str) -> None:
    assert extract_profile_from_path(path) == "abc123.default"


# ---------------------------------------------------------------------------
# Every Firefox extractor: found files and their labels
# ---------------------------------------------------------------------------

# macOS, Tor Browser in /Applications: data in the user's Library
TOR_MAC = "Users/alice/Library/Application Support/TorBrowser-Data/Browser/xyz987.default"
# macOS, Tor Browser somewhere else: data next to the application
TOR_MAC_PORTABLE = "Users/alice/Desktop/Tools/TorBrowser-Data/Browser/pqr456.default"
# A Firefox profile of a user whose name contains "tor-browser"
FIREFOX_PROFILE = "Users/mentor-browser/AppData/Roaming/Mozilla/Firefox/Profiles/abcd1234.default-release"

# Extractor -> a file of a profile that it copies
EXTRACTOR_FILES = {
    "firefox_autofill": "formhistory.sqlite",
    "firefox_bookmarks": "places.sqlite",
    "firefox_browser_storage": "webappsstore.sqlite",
    "firefox_config": "prefs.js",
    "firefox_cookies": "cookies.sqlite",
    "firefox_downloads": "places.sqlite",
    "firefox_extensions": "extensions.json",
    "firefox_favicons": "favicons.sqlite",
    "firefox_history": "places.sqlite",
    "firefox_permissions": "permissions.sqlite",
    "firefox_sessions": "sessionstore.jsonlz4",
    "firefox_sync_data": "signedInUser.json",
    "firefox_transport_security": "SiteSecurityServiceState.txt",
}

TOR_FOUND = [("tor", "xyz987.default", TOR_MAC), ("tor", "pqr456.default", TOR_MAC_PORTABLE)]
FIREFOX_FOUND = [("firefox", "abcd1234.default-release", FIREFOX_PROFILE)]


def test_every_firefox_profile_extractor_is_covered(extractor_registry_names) -> None:
    """A new Firefox extractor needs an entry in EXTRACTOR_FILES.

    Firefox Cache searches for ``cache2`` folders and gives no browser label;
    Tor State is tested below.
    """
    firefox = {name for name in extractor_registry_names if name.startswith("firefox_")}
    assert firefox == set(EXTRACTOR_FILES)


def _run(name, browsers, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch, paths) -> dict:
    root = tmp_path / "partition1"
    root.mkdir()
    patch_open_ewf_partition(monkeypatch, {1: root})
    for path in paths:
        write_file(root, path, b"x" * 64)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 1)
    output_dir = tmp_path / "output"
    config = {
        "evidence_conn": evidence_db,
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "browsers": browsers,
    }
    extractor_registry.get(name).run_extraction(PartitionFS(root, 1, EWF_PATHS), output_dir, config, mock_callbacks())
    return json.loads((output_dir / "manifest.json").read_text())


def _found(manifest: dict) -> List[Tuple[str, str, str]]:
    """(browser, profile, profile folder) of every file in a manifest."""
    entries = manifest.get("files") or manifest.get("storage_locations") or []
    return sorted(
        (entry["browser"], entry["profile"], str(Path(entry["logical_path"]).parent).lstrip("/"))
        for entry in entries
    )


@pytest.mark.parametrize("name", sorted(EXTRACTOR_FILES))
@pytest.mark.parametrize(
    "browsers,expected",
    [
        (["tor"], TOR_FOUND),
        (["firefox"], FIREFOX_FOUND),
        (["firefox", "firefox_esr", "tor"], TOR_FOUND + FIREFOX_FOUND),
    ],
    ids=["tor", "firefox", "all"],
)
def test_extractor_finds_and_labels_the_profiles(
    name, browsers, expected, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    """Tor Browser for macOS is found, and a user name does not make Firefox Tor Browser.

    With Tor Browser deselected, the Firefox profile of ``mentor-browser`` was
    dropped as a Tor Browser profile; with only Tor Browser selected it was
    copied as one.
    """
    file_name = EXTRACTOR_FILES[name]
    paths = [f"{folder}/{file_name}" for folder in (TOR_MAC, TOR_MAC_PORTABLE, FIREFOX_PROFILE)]

    manifest = _run(name, browsers, extractor_registry, case_context, evidence_db, tmp_path, monkeypatch, paths)

    assert manifest["status"] == "ok"
    assert _found(manifest) == sorted(expected)


def test_tor_state_finds_the_macos_data_folder(
    extractor_registry, case_context, evidence_db, tmp_path, monkeypatch,
) -> None:
    paths = [
        "Users/alice/Library/Application Support/TorBrowser-Data/Tor/torrc",
        "Users/alice/Library/Application Support/TorBrowser-Data/Tor/state",
        "Users/alice/Desktop/Tools/TorBrowser-Data/Tor/torrc",
        "Users/alice/Desktop/Tools/TorBrowser-Data/Tor/keys/secret_id_key",
        # Not a Tor data folder
        "Users/tor-browser/Documents/Tor/torrc",
        "Users/alice/Library/Application Support/TorBrowser-Data/Browser/xyz987.default/state",
    ]

    manifest = _run("tor_state", ["tor"], extractor_registry, case_context, evidence_db, tmp_path, monkeypatch, paths)

    assert manifest["status"] == "ok"
    assert sorted(entry["logical_path"].lstrip("/") for entry in manifest["files"]) == sorted(paths[:4])
    assert {entry["browser"] for entry in manifest["files"]} == {"tor"}
