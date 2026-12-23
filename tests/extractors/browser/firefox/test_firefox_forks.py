"""Firefox forks: label, profile name, cache rows and old schemas (#3).

Waterfox, LibreWolf, Floorp, Mullvad Browser, Pale Moon, GNU IceCat and Zen
Browser keep the files of Firefox in folders of their own. That every extractor
searches these folders is tested with the roots of all browsers in
``test_profile_root_patterns.py`` and ``test_profile_root_anchored.py``.
"""
from __future__ import annotations

import sqlite3
import time

import pytest

from extractors.browser.firefox._parsers import parse_bookmarks, parse_cookies, parse_history_visits
from extractors.browser.firefox._patterns import (
    FIREFOX_BROWSERS,
    FIREFOX_FORKS,
    LABEL_ONLY_BROWSERS,
    detect_browser_from_path,
    extract_profile_from_path,
    fork_profile_from_path,
    root_tail,
)
from extractors.browser.firefox.autofill._parsers import parse_formhistory
from extractors.browser.firefox.cache.strategies import extract_profile_from_path as cache_profile
from extractors.browser.firefox.downloads._parsers import parse_downloads
from extractors.browser.firefox.permissions._parsers import parse_permissions_file
from tests.extractors.browser.firefox.test_cache_deleted import (
    KEY_LIVE,
    entry_bytes,
    entry_name,
    index_bytes,
    ingest,
    manifest_entry,
    write_run,
)

PROFILE = "abcd1234.default-release"

FORK_ROOTS = [
    (fork, root)
    for fork in FIREFOX_FORKS
    for root in dict.fromkeys(
        root_tail(root)
        for key in ("profile_roots", "cache_roots")
        for root in FIREFOX_BROWSERS[fork][key]
    )
]
FORK_ROOT_IDS = [f"{fork}:{root}" for fork, root in FORK_ROOTS]


def test_every_browser_is_firefox_tor_a_label_or_a_fork() -> None:
    """A browser added later must be in one of the groups, or it gets no label."""
    assert set(FIREFOX_BROWSERS) == {"firefox", "tor"} | set(LABEL_ONLY_BROWSERS) | set(FIREFOX_FORKS)


@pytest.mark.parametrize("fork,root", FORK_ROOTS, ids=FORK_ROOT_IDS)
def test_every_root_gives_the_label_and_the_profile(fork: str, root: str) -> None:
    folder = root.replace("*", "_beta")
    for prefix in ("", "/", "/home/alice/", "/Windows.old/Users/tor-browser/"):
        path = f"{prefix}{folder}/{PROFILE}/places.sqlite"
        for form in (path, path.upper()):
            assert detect_browser_from_path(form) == fork, form
            assert extract_profile_from_path(form).lower() == PROFILE, form
    # A file in the root itself has no profile folder
    assert extract_profile_from_path(f"/x/{folder}/places.sqlite") == "Default"


@pytest.mark.parametrize("fork,root", FORK_ROOTS, ids=FORK_ROOT_IDS)
def test_a_longer_folder_name_is_not_the_fork(fork: str, root: str) -> None:
    folder = root.replace("*", "_beta")
    for path in (f"/x/My{folder}/{PROFILE}/places.sqlite", f"/x/{folder}Old/{PROFILE}/places.sqlite"):
        assert detect_browser_from_path(path) != fork, path


@pytest.mark.parametrize("user", [
    "waterfox", "librewolf", "floorp", "floorp-fan", "mullvad", "mullvad-browser", "Pale Moon",
    "icecat", "zen", "victor", "tor-browser", ".waterfox", ".librewolf", ".floorp", ".zen",
])
@pytest.mark.parametrize("below,browser", [
    ("AppData/Roaming/Mozilla/Firefox/Profiles/x.default/places.sqlite", "firefox"),
    (".mozilla/firefox/x.default-esr/places.sqlite", "firefox_esr"),
    ("Library/Application Support/Firefox/Profiles/x.dev-edition-default/places.sqlite", "firefox_developer"),
    ("Desktop/Tor Browser/Browser/TorBrowser/Data/Browser/profile.default/places.sqlite", "tor"),
    (".tor-browser/profile.default/places.sqlite", "tor"),
    # A folder of the user that completes the root of a fork (*/zen/Profiles)
    ("Profiles/.mozilla/firefox/x.default/places.sqlite", "firefox"),
    ("Data/.mozilla/firefox/x.default/places.sqlite", "firefox"),
    ("AppData/Roaming/LibreWolf/Profiles/x.default/places.sqlite", "librewolf"),
])
def test_the_name_of_a_user_does_not_count(user: str, below: str, browser: str) -> None:
    assert detect_browser_from_path(f"/Users/{user}/{below}") == browser


@pytest.mark.parametrize("path,browser,profile", [
    # What lies in a profile is named by its content
    ("/home/a/.librewolf/p.default/extensions/tor-browser-helper@example.org.xpi", "librewolf", "p.default"),
    ("/home/a/.mozilla/firefox/p.default/storage/.zen/x/data.sqlite", "firefox", "p.default"),
    ("/home/a/.waterfox/p.default-esr/places.sqlite", "waterfox", "p.default-esr"),
    ("/home/a/.floorp/p.dev-edition-default/places.sqlite", "floorp", "p.dev-edition-default"),
    # The layout of Tor Browser counts wherever it is
    ("/D/Floorp/Profiles/Tor/TorBrowser/Data/Browser/profile.default/places.sqlite", "tor", "profile.default"),
    # Folders between the root and the profile
    ("/Users/a/Desktop/Mullvad Browser/Data/Profiles/p.default/places.sqlite", "mullvad", "p.default"),
    ("/Users/a/Desktop/Mullvad Browser/Data/Caches/Profiles/p.default/cache2/index", "mullvad", "p.default"),
    ("/data/data/org.gnu.icecat/files/mozilla/p.default/permissions.sqlite", "icecat", "p.default"),
    ("/data/data/org.gnu.icecat/files/places.sqlite", "icecat", "Default"),
    # Mullvad Browser is not Tor Browser, IceCat is not Firefox
    ("/home/a/.mozilla/icecat/p.default/places.sqlite", "icecat", "p.default"),
])
def test_label_and_profile_of_single_paths(path: str, browser: str, profile: str) -> None:
    assert detect_browser_from_path(path) == browser
    assert extract_profile_from_path(path) == profile


@pytest.mark.parametrize("path,browser,profile", [
    # A home folder copied without the user: only the dot folder names a browser
    ("/home/.zen/p.default/places.sqlite", "zen", "p.default"),
    ("/home/.config/librewolf/librewolf/p.default/places.sqlite", "librewolf", "p.default"),
    # Folders of Firefox before the folder of the fork
    ("/D/FirefoxPortable/Data/profile/storage/.zen/x/data.sqlite", "firefox", None),
    ("/data/data/org.mozilla.firefox/files/mozilla/p.default/.zen/x/data.sqlite", "firefox", None),
    ("/D/org.gnu.icecat-src/.mozilla/firefox/p.default/files/x/places.sqlite", "firefox", "p.default"),
    # A root of Firefox with a "*" that reaches to the folder of the fork or past it
    ("/D/FirefoxPortable backup/Floorp/data/profile/p.default/places.sqlite", "floorp", "p.default"),
    ("/D/org.mozilla.firefox-old/x/.zen/p.default/files/places.sqlite", "zen", "p.default"),
    ("/home/.zen/p.default/home/.waterfox/q.default/places.sqlite", "zen", "p.default"),
    # A profile named like a folder that is skipped below other roots
    ("/home/a/.librewolf/profiles/places.sqlite", "librewolf", "profiles"),
    ("/D/Floorp/data/profile/profile/places.sqlite", "floorp", "profile"),
    ("/Users/a/AppData/Roaming/zen/Profiles/mozilla/places.sqlite", "zen", "mozilla"),
    # A backslash is a letter of a Linux file name
    ("/home/a/.zen/p\\q.default/places.sqlite", "zen", "p\\q.default"),
    # Only a folder of Firefox makes a profile name mean ESR or Developer Edition
    ("/Users/a/AppData/Local/Thunderbird/Profiles/x.default-esr/cache2/index", "firefox", "x.default-esr"),
    ("/Users/a/AppData/Local/Thunderbird/Profiles/x.dev-edition-default/cache2/index", "firefox",
     "x.dev-edition-default"),
])
def test_what_does_not_make_a_fork_or_a_label(path: str, browser: str, profile) -> None:
    assert detect_browser_from_path(path) == browser
    if profile is None:
        assert fork_profile_from_path(path) is None
    else:
        assert extract_profile_from_path(path) == profile


@pytest.mark.parametrize("above", ["/srv/profiles/alice", "/srv/Profiles/alice", "/home/zen/Profiles/old"])
@pytest.mark.parametrize("below,profile", [
    (".mozilla/firefox/x.default", "x.default"),
    (".config/mozilla/firefox/x.default", "x.default"),
    (".mozilla/firefox/Profiles/x.default", "x.default"),
    (".mozilla/firefox/Profiles", "Profiles"),
    ("AppData/Roaming/Mozilla/Firefox/Profiles/x.default", "x.default"),
    ("APPDATA/ROAMING/MOZILLA/FIREFOX/PROFILES/x.default", "x.default"),
    ("tor-browser/Browser/TorBrowser/Data/Browser/profile.default", "profile.default"),
    (".librewolf/x.default", "x.default"),
])
def test_a_folder_profiles_above_a_profile_does_not_name_it(above: str, below: str, profile: str) -> None:
    assert extract_profile_from_path(f"{above}/{below}/places.sqlite") == profile


@pytest.mark.parametrize("name,browser", [
    ("x.default-esr", "firefox_esr"), ("x.dev-edition-default", "firefox_developer"), ("x.default", "firefox"),
])
@pytest.mark.parametrize("folder", [
    "/home/a/.mozilla/firefox", "/home/a/.config/mozilla/firefox", "/home/a/.cache/mozilla/firefox",
    "/Users/a/AppData/Local/Mozilla/Firefox/Profiles", "/Users/a/Library/Caches/Firefox/Profiles",
])
def test_profile_and_cache_have_the_same_label(folder: str, name: str, browser: str) -> None:
    assert detect_browser_from_path(f"{folder}/{name}/cache2/entries/AB") == browser


def test_no_fork_gives_no_fork_profile() -> None:
    assert fork_profile_from_path("/home/a/.mozilla/firefox/p.default/places.sqlite") is None


def test_long_path_is_answered_in_time() -> None:
    path = "/org.gnu.icecat/.config/mullvad" * 1000 + "/x/places.sqlite"
    start = time.perf_counter()
    assert detect_browser_from_path(path) == "firefox"
    assert time.perf_counter() - start < 1.0


# ---------------------------------------------------------------------------
# Firefox Cache
# ---------------------------------------------------------------------------

CACHES = [
    ("Users/a/AppData/Local/LibreWolf/Profiles/lw.default/cache2", "librewolf", "lw.default"),
    ("home/a/.cache/zen/ze.default/cache2", "zen", "ze.default"),
    ("home/a/.cache/moonchild productions/pale moon/pm.default/cache2", "pale_moon", "pm.default"),
    ("home/a/tor-browser/Browser/TorBrowser/Data/Browser/profile.default/cache2", "tor", "profile.default"),
    ("home/a/.cache/mozilla/firefox/ff.default/cache2", "firefox", "ff.default"),
    # No browser of the family: as before
    ("Users/a/AppData/Local/Thunderbird/Profiles/tb.default/cache2", "firefox", "tb.default"),
]


@pytest.mark.parametrize("folder,browser,profile", CACHES)
def test_cache_profile(folder: str, browser: str, profile) -> None:
    assert cache_profile(f"{folder}/entries/AB") == profile


@pytest.mark.parametrize("above", ["", "/srv/profiles/alice/", "/srv/Profiles/alice/", "/srv/PROFILES/alice/"])
@pytest.mark.parametrize("below,profile", [
    (".cache/mozilla/firefox/x.default", "x.default"),
    ("snap/firefox/common/.cache/mozilla/firefox/x.default", "x.default"),
    (".var/app/org.mozilla.firefox/cache/mozilla/firefox/x.default", "x.default"),
    (".mozilla/firefox/x.default", "x.default"),
    ("AppData/Local/Mozilla/Firefox/Profiles/x.default", "x.default"),
    ("APPDATA/LOCAL/MOZILLA/FIREFOX/PROFILES/x.default", "x.default"),
    ("Library/Caches/Firefox/Profiles/x.default", "x.default"),
    (".cache/librewolf/x.default", "x.default"),
    # Tor Browser: before, empty or the folder below "profiles"
    ("tor-browser/Browser/TorBrowser/Data/Browser/profile.default", "profile.default"),
    ("Tor Browser/Browser/TorBrowser/Data/Browser/Caches/profile.default", "profile.default"),
    ("Tor Browser/Data/Browser/profile.default", "profile.default"),
    # No known browser: the folder directly above cache2
    ("AppData/Local/Thunderbird/Profiles/x.default", "x.default"),
    ("APPDATA/LOCAL/THUNDERBIRD/PROFILES/x.default", "x.default"),
    ("backup/mozilla/firefox/x.default", "x.default"),
    # No profile in the path: empty, not "Default" and not the folder above
    (".cache/thunderbird/x.default", None),
    ("FirefoxPortable/Data/profile", None),
    ("Mozilla/Firefox/Profiles", None),
    (".librewolf", None),
    ("AppData/Local/LibreWolf/Profiles", None),
    ("AppData/Local/LibreWolf/Profiles/Default", "Default"),
    ("Documents", None),
])
def test_cache_profile_below_a_folder_profiles(above: str, below: str, profile) -> None:
    """``/srv/profiles/alice/.cache/mozilla/firefox/x.default`` gave ``alice`` (#247)."""
    for part in ("entries/AB", "index", "index.log", "doomed/1", "trash/1/AB", "entries/AB:Zone.Identifier"):
        assert cache_profile(f"{above}{below}/cache2/{part}") == profile, part


@pytest.mark.parametrize("path", ["cache2/entries/AB", "/cache2/index", "", "/home/profile.x/cache/cache2/index"])
def test_cache_without_a_profile_folder(path: str) -> None:
    assert cache_profile(path) is None


@pytest.mark.parametrize("folder", [
    "/home/a/.cache/mozilla/firefox/x.default", "/Users/a/AppData/Local/Mozilla/Firefox/Profiles/x.default",
    "/home/a/tor-browser/Browser/TorBrowser/Data/Browser/profile.default", "/home/a/.zen/x.default",
])
def test_cache_and_the_other_extractors_name_a_profile_alike(folder: str) -> None:
    assert cache_profile(f"{folder}/cache2/index") == extract_profile_from_path(f"{folder}/places.sqlite")


@pytest.mark.parametrize("folder,browser,profile", CACHES)
def test_cache_rows_have_the_browser_of_the_path(
    folder, browser, profile, tmp_path, case_context, evidence_db,
) -> None:
    """Inventory, index and journal rows held the constant ``firefox``."""
    entry = f"{folder}/entries/{entry_name(KEY_LIVE)}"
    journal_entry = "AB" * 20
    # A journal holds the records of an index without its header
    journal = index_bytes([journal_entry])[16:]
    write_run(tmp_path, [
        (manifest_entry(entry), entry_bytes(KEY_LIVE)),
        (manifest_entry(f"{folder}/index", artifact_type="cache_index"), index_bytes([entry_name(KEY_LIVE)])),
        (manifest_entry(f"{folder}/index.log", artifact_type="cache_journal"), journal),
    ])
    ingest(tmp_path, evidence_db, case_context)
    assert evidence_db.execute(
        "SELECT DISTINCT browser FROM browser_cache_inventory WHERE artifact_type = 'cache_firefox'"
    ).fetchall()[0][0] == browser
    rows = evidence_db.execute("SELECT UPPER(entry_hash), browser FROM firefox_cache_index").fetchall()
    assert sorted(map(tuple, rows)) == sorted([(entry_name(KEY_LIVE).upper(), browser), (journal_entry, browser)])


# ---------------------------------------------------------------------------
# The schema of Firefox 52, from which Pale Moon comes
# ---------------------------------------------------------------------------


def test_places_and_cookies_of_an_old_schema_are_read(tmp_path) -> None:
    """No ``description``, ``origin_id`` or sync columns in places.sqlite, no
    ``sameSite`` in cookies.sqlite, and favicons in places.sqlite."""
    places = tmp_path / "places.sqlite"
    conn = sqlite3.connect(places)
    conn.executescript("""
    CREATE TABLE moz_places (id INTEGER PRIMARY KEY, url LONGVARCHAR, title LONGVARCHAR, rev_host LONGVARCHAR,
      visit_count INTEGER DEFAULT 0, hidden INTEGER DEFAULT 0 NOT NULL, typed INTEGER DEFAULT 0 NOT NULL,
      favicon_id INTEGER, frecency INTEGER DEFAULT -1 NOT NULL, last_visit_date INTEGER, guid TEXT,
      foreign_count INTEGER DEFAULT 0 NOT NULL);
    CREATE TABLE moz_historyvisits (id INTEGER PRIMARY KEY, from_visit INTEGER, place_id INTEGER,
      visit_date INTEGER, visit_type INTEGER, session INTEGER);
    CREATE TABLE moz_bookmarks (id INTEGER PRIMARY KEY, type INTEGER, fk INTEGER DEFAULT NULL, parent INTEGER,
      position INTEGER, title LONGVARCHAR, keyword_id INTEGER, folder_type TEXT, dateAdded INTEGER,
      lastModified INTEGER, guid TEXT);
    CREATE TABLE moz_favicons (id INTEGER PRIMARY KEY, url LONGVARCHAR UNIQUE, data BLOB,
      mime_type VARCHAR(32), expiration LONG);
    INSERT INTO moz_places(id, url, title, visit_count, last_visit_date)
      VALUES (1, 'https://a.example/', 'A', 1, 1700000000000000);
    INSERT INTO moz_historyvisits(from_visit, place_id, visit_date, visit_type) VALUES (0, 1, 1700000000000000, 1);
    INSERT INTO moz_bookmarks(id, type, fk, parent, position, title, dateAdded, lastModified, guid)
      VALUES (10, 1, 1, 0, 0, 'A', 1700000000000000, 1700000000000000, 'g');
    """)
    conn.close()
    cookies = tmp_path / "cookies.sqlite"
    conn = sqlite3.connect(cookies)
    conn.executescript("""
    CREATE TABLE moz_cookies (id INTEGER PRIMARY KEY, baseDomain TEXT, originAttributes TEXT NOT NULL DEFAULT '',
      name TEXT, value TEXT, host TEXT, path TEXT, expiry INTEGER, lastAccessed INTEGER, creationTime INTEGER,
      isSecure INTEGER, isHttpOnly INTEGER, appId INTEGER DEFAULT 0, inBrowserElement INTEGER DEFAULT 0);
    INSERT INTO moz_cookies(baseDomain, name, value, host, path, expiry, lastAccessed, creationTime, isSecure,
      isHttpOnly) VALUES ('a.example', 'n', 'v', '.a.example', '/', 1800000000, 1700000000000000,
      1700000000000000, 1, 0);
    """)
    conn.close()
    assert [visit.url for visit in parse_history_visits(places)] == ["https://a.example/"]
    assert [bookmark.url for bookmark in parse_bookmarks(places)] == ["https://a.example/"]
    assert [(cookie.name, cookie.value) for cookie in parse_cookies(cookies)] == [("n", "v")]


def test_downloads_form_history_and_permissions_of_an_old_schema_are_read(tmp_path) -> None:
    """``moz_annos`` with its MIME type column, form history without the tables
    for the source of an entry, permissions with ``origin``."""
    places = tmp_path / "places.sqlite"
    conn = sqlite3.connect(places)
    conn.executescript("""
    CREATE TABLE moz_places (id INTEGER PRIMARY KEY, url LONGVARCHAR, title LONGVARCHAR, rev_host LONGVARCHAR,
      visit_count INTEGER DEFAULT 0, hidden INTEGER DEFAULT 0 NOT NULL, typed INTEGER DEFAULT 0 NOT NULL,
      favicon_id INTEGER, frecency INTEGER DEFAULT -1 NOT NULL, last_visit_date INTEGER, guid TEXT,
      foreign_count INTEGER DEFAULT 0 NOT NULL);
    CREATE TABLE moz_historyvisits (id INTEGER PRIMARY KEY, from_visit INTEGER, place_id INTEGER,
      visit_date INTEGER, visit_type INTEGER, session INTEGER);
    CREATE TABLE moz_anno_attributes (id INTEGER PRIMARY KEY, name VARCHAR(32) UNIQUE NOT NULL);
    CREATE TABLE moz_annos (id INTEGER PRIMARY KEY, place_id INTEGER NOT NULL, anno_attribute_id INTEGER,
      mime_type VARCHAR(32) DEFAULT NULL, content LONGVARCHAR, flags INTEGER DEFAULT 0,
      expiration INTEGER DEFAULT 0, type INTEGER DEFAULT 0, dateAdded INTEGER DEFAULT 0,
      lastModified INTEGER DEFAULT 0);
    INSERT INTO moz_places(id, url, last_visit_date) VALUES (1, 'https://a.example/f.zip', 1700000000000000);
    INSERT INTO moz_anno_attributes VALUES (1, 'downloads/destinationFileURI'), (2, 'downloads/metaData');
    INSERT INTO moz_annos(place_id, anno_attribute_id, content) VALUES
      (1, 1, 'file:///home/a/f.zip'), (1, 2, '{"state":1,"endTime":1700000000000,"fileSize":5}');
    """)
    conn.close()
    forms = tmp_path / "formhistory.sqlite"
    conn = sqlite3.connect(forms)
    conn.executescript("""
    CREATE TABLE moz_formhistory (id INTEGER PRIMARY KEY, fieldname TEXT NOT NULL, value TEXT NOT NULL,
      timesUsed INTEGER, firstUsed INTEGER, lastUsed INTEGER, guid TEXT);
    CREATE TABLE moz_deleted_formhistory (id INTEGER PRIMARY KEY, timeDeleted INTEGER, guid TEXT);
    INSERT INTO moz_formhistory VALUES (1, 'q', 'word', 2, 1700000000000000, 1700000000000000, 'g');
    """)
    conn.close()
    permissions = tmp_path / "permissions.sqlite"
    conn = sqlite3.connect(permissions)
    conn.executescript("""
    CREATE TABLE moz_perms (id INTEGER PRIMARY KEY, origin TEXT, type TEXT, permission INTEGER,
      expireType INTEGER, expireTime INTEGER, modificationTime INTEGER);
    INSERT INTO moz_perms VALUES (1, 'https://a.example', 'geo', 1, 0, 0, 1700000000000);
    """)
    conn.close()
    entry = {"browser": "pale_moon", "profile": "p.default", "logical_path": "x"}
    assert [(d.url, d.target_path, d.total_bytes) for d in parse_downloads(places)] == [
        ("https://a.example/f.zip", "/home/a/f.zip", 5)]
    history, deleted = parse_formhistory(forms, "pale_moon", entry, "r", "t")
    assert [(r["name"], r["value"], r["count"]) for r in history] == [("q", "word", 2)]
    assert deleted == []
    assert [(r["origin"], r["raw_type"], r["raw_value"]) for r in parse_permissions_file(
        permissions, entry, "r", "t")] == [("https://a.example", "geo", 1)]
