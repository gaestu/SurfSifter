"""Re-ingestion fixtures of the Safari extractors (#132)."""
from __future__ import annotations

import json
import plistlib
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ._base import RUN_ID, TIMESTAMP, ReingestFixture, write_manifest

SAFARI_DIR = "Users/alice/Library/Safari/"
# The run folder of Safari Cache and Safari Favicons. It is named as a run
# folder is (it starts with the time, so the last run's manifest is found),
# but not by the run id: the test gives the output of a new extraction by
# replacing the run id, and the stored path of a copy names its folder, which
# a new extraction does not rename.
RUN_FOLDER = "20260101T000000_folder"


def _entry(path: Path, source: str, artifact_type=None, **extra) -> dict:
    # Paths of the copies are relative to the output folder (#174); a copy
    # in a run folder gives its path in ``extra``
    entry = {"local_path": path.name, "source_path": source, "profile": "alice", "user": "alice",
             "partition_index": 1, "fs_type": "HFS+", "size_bytes": path.stat().st_size,
             "md5": "0" * 32, "sha256": "0" * 64}
    if artifact_type:
        entry["artifact_type"] = artifact_type
    entry.update(extra)
    return entry


def history(out: Path, mp, *, run_id=RUN_ID):
    db = out / "History.db"
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE history_items (id INTEGER PRIMARY KEY, url TEXT, domain_expansion TEXT)")
    conn.execute("CREATE TABLE history_visits (id INTEGER PRIMARY KEY, history_item INTEGER, visit_time REAL,"
                 " title TEXT, redirect_source INTEGER, redirect_destination INTEGER)")
    conn.execute("INSERT INTO history_items (id, url) VALUES (1, 'https://a.example/')")
    conn.execute("INSERT INTO history_items (id, url) VALUES (2, 'https://b.example/')")
    for item, visit_time in ((1, 730000000), (1, 730000100), (2, 730000200)):
        conn.execute("INSERT INTO history_visits (history_item, visit_time, title) VALUES (?, ?, 'T')",
                     (item, visit_time))
    conn.commit()
    conn.close()
    write_manifest(out, [_entry(db, SAFARI_DIR + "History.db", "history_db")], run_id=run_id)


def bookmarks(out: Path, mp, *, run_id=RUN_ID):
    path = out / "Bookmarks.plist"
    path.write_bytes(plistlib.dumps({
        "WebBookmarkType": "WebBookmarkTypeList", "Title": "Menu",
        "Children": [
            {"WebBookmarkType": "WebBookmarkTypeLeaf", "URLString": "https://bm1.example/",
             "URIDictionary": {"title": "BM1"}},
            {"WebBookmarkType": "WebBookmarkTypeList", "Title": "Tech", "Children": [
                {"WebBookmarkType": "WebBookmarkTypeLeaf", "URLString": "https://bm2.example/",
                 "URIDictionary": {"title": "BM2"}}]},
        ]}, fmt=plistlib.FMT_BINARY))
    write_manifest(out, [_entry(path, SAFARI_DIR + "Bookmarks.plist", "bookmarks")], run_id=run_id)


def cookies(out: Path, mp, *, run_id=RUN_ID):
    import binarycookies
    from binarycookies.models import Cookie, Flag

    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    entries = [Cookie(name=f"n{index}", value=f"v{index}", url=f".c{index}.example", path="/",
                      create_datetime=now, expiry_datetime=now + timedelta(days=30), flag=Flag.SECURE)
               for index in range(2)]
    path = out / "Cookies.binarycookies"
    with open(path, "wb") as handle:
        binarycookies.dump(entries, handle)
    write_manifest(out, [_entry(path, SAFARI_DIR + "Cookies.binarycookies", "cookies")], run_id=run_id)


def downloads(out: Path, mp, *, run_id=RUN_ID):
    path = out / "Downloads.plist"
    path.write_bytes(plistlib.dumps([
        {"DownloadEntryURL": "https://dl.example/file.zip", "DownloadEntryPath": "/Users/alice/Downloads/file.zip",
         "DownloadEntryProgressTotalToLoad": 1000, "DownloadEntryProgressBytesSoFar": 1000},
        {"DownloadEntryURL": "https://dl.example/b.dmg", "DownloadEntryPath": "/Users/alice/Downloads/b.dmg",
         "DownloadEntryProgressTotalToLoad": 2000},
    ], fmt=plistlib.FMT_BINARY))
    write_manifest(out, [_entry(path, SAFARI_DIR + "Downloads.plist", "downloads")], run_id=run_id)


def sessions(out: Path, mp, *, run_id=RUN_ID):
    last_session = out / "LastSession.plist"
    last_session.write_bytes(plistlib.dumps({"SessionWindows": [{
        "SelectedTabIndex": 0, "IsPrivateWindow": False,
        "TabStates": [
            {"TabURL": "https://s1.example/", "TabTitle": "S1", "TabUUID": "u1", "LastVisitTime": 730000000.0,
             "BackForwardList": {"Entries": [{"URL": "https://nav1.example/", "Title": "N1"},
                                             {"URL": "https://nav2.example/", "Title": "N2"}]}},
            {"TabURL": "https://s2.example/", "TabTitle": "S2", "TabUUID": "u2", "LastVisitTime": 730000100.0},
        ]}]}, fmt=plistlib.FMT_BINARY))
    closed = out / "RecentlyClosedTabs.plist"
    closed.write_bytes(plistlib.dumps([
        {"TabURL": "https://closed.example/", "TabTitle": "C", "DateClosed": datetime(2026, 1, 1)},
    ], fmt=plistlib.FMT_BINARY))
    write_manifest(out, [
        _entry(last_session, SAFARI_DIR + "LastSession.plist", "last_session"),
        _entry(closed, SAFARI_DIR + "RecentlyClosedTabs.plist", "recently_closed_tabs"),
    ], run_id=run_id)


def reading_list(out: Path, mp):
    path = out / "Bookmarks.plist"
    path.write_bytes(plistlib.dumps({
        "WebBookmarkType": "WebBookmarkTypeList", "Title": "", "Children": [
            {"WebBookmarkType": "WebBookmarkTypeList", "Title": "com.apple.ReadingList", "Children": [
                {"WebBookmarkType": "WebBookmarkTypeLeaf", "URLString": "https://rl1.example/a",
                 "URIDictionary": {"title": "RL1"},
                 "ReadingList": {"DateAdded": datetime(2024, 6, 15, 10, 30), "PreviewText": "p",
                                 "FetchResult": 1}},
                {"WebBookmarkType": "WebBookmarkTypeLeaf", "URLString": "https://rl2.example/",
                 "URIDictionary": {"title": "RL2"}, "ReadingList": {"DateAdded": datetime(2024, 7, 1)}},
            ]}]}, fmt=plistlib.FMT_BINARY))
    write_manifest(out, [_entry(path, SAFARI_DIR + "Bookmarks.plist", "reading_list_plist")])


def top_sites(out: Path, mp):
    path = out / "TopSites.plist"
    path.write_bytes(plistlib.dumps({
        "TopSites": [{"TopSiteURLString": "https://ts1.example/", "TopSiteTitle": "T1"},
                     {"TopSiteURLString": "https://ts2.example/", "TopSiteTitle": "T2", "TopSiteIsBuiltIn": True}],
        "BannedURLStrings": ["https://banned.example/"],
    }, fmt=plistlib.FMT_BINARY))
    write_manifest(out, [_entry(path, SAFARI_DIR + "TopSites.plist", "top_sites_plist")])


def extensions(out: Path, mp):
    path = out / "Extensions.plist"
    path.write_bytes(plistlib.dumps({"Installed Extensions": [
        {"Bundle Identifier": "com.example.ext1", "Archive File Name": "Ext1.safariextz", "Bundle Version": "1.0",
         "Enabled": True, "Added Date": datetime(2024, 1, 1), "Apple-signed": False},
        {"Bundle Identifier": "com.example.ext2", "Bundle Directory Name": "Ext2", "Bundle Version": "2.0",
         "Enabled": False},
    ]}, fmt=plistlib.FMT_BINARY))
    write_manifest(out, [_entry(path, SAFARI_DIR + "Extensions/Extensions.plist", "extensions_plist")])


def storage(out: Path, mp):
    from tests.extractors.browser.safari.storage.test_parsers import _create_indexeddb_db, _create_localstorage_db

    local_storage = out / "https_a.example_0.localstorage"
    _create_localstorage_db(local_storage, [
        {"key": "profile", "value": "mail alice@mailhost.org see https://store.example/page?x=1"},
        {"key": "theme", "value": "dark"},
    ])
    indexeddb = out / "IndexedDB.sqlite3"
    _create_indexeddb_db(indexeddb, object_stores={1: "users"}, records=[
        {"store_id": 1, "key": "k1", "value": "bob@mailhost.net https://idb.example/path"}])

    def location(path, storage_type, origin, folder):
        return {"storage_type": storage_type, "browser": "safari", "user": "alice", "origin": origin,
                "extracted_path": path.name, "logical_path": f"Users/alice/Library/WebKit/{folder}/{path.name}",
                "partition_index": 1, "fs_type": "HFS+", "size_bytes": path.stat().st_size,
                "md5": "0" * 32, "sha256": "0" * 64}

    (out / "manifest.json").write_text(json.dumps({
        "run_id": RUN_ID, "status": "ok", "extraction_timestamp_utc": TIMESTAMP,
        "storage_locations": [location(local_storage, "local_storage", "https://a.example", "LocalStorage"),
                              location(indexeddb, "indexeddb", "https://b.example", "IndexedDB")],
    }))


def cache(out: Path, mp):
    from tests.extractors.browser.safari.cache.test_ingestion import _create_cache_db

    run_dir = out / RUN_FOLDER
    run_dir.mkdir(parents=True, exist_ok=True)
    db = run_dir / "Cache.db"
    _create_cache_db(db, add_unknown_table=True)
    relative = db.relative_to(out).as_posix()
    write_manifest(run_dir, [_entry(db, "Users/alice/Library/Caches/com.apple.Safari/Cache.db", "cache_db",
                                    local_path=relative, extracted_path=relative)])


def favicons(out: Path, mp):
    from tests.extractors.test_favicon_counts import _png_bytes, _safari_run

    _safari_run(out, RUN_ID, _png_bytes())
    (out / RUN_ID).rename(out / RUN_FOLDER)
    # The paths of the copies as the extractor writes them: relative to the
    # output folder (#174)
    manifest_path = out / RUN_FOLDER / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    for entry in manifest["files"]:
        copy = Path(entry["local_path"]).relative_to(out / RUN_ID)
        entry["local_path"] = (Path(RUN_FOLDER) / copy).as_posix()
    manifest_path.write_text(json.dumps(manifest))


FIXTURES = {
    "safari_history": ReingestFixture(history, ("browser_history", "urls")),
    "safari_bookmarks": ReingestFixture(bookmarks, ("bookmarks", "urls")),
    "safari_cookies": ReingestFixture(cookies, ("cookies", "urls")),
    "safari_downloads": ReingestFixture(downloads, ("browser_downloads", "urls")),
    "safari_sessions": ReingestFixture(sessions, ("session_tabs", "urls")),
    "safari_reading_list": ReingestFixture(reading_list, ("bookmarks", "urls")),
    "safari_top_sites": ReingestFixture(top_sites, ("top_sites", "urls")),
    "safari_extensions": ReingestFixture(extensions, ("browser_extensions",)),
    "safari_storage": ReingestFixture(storage, ("local_storage", "indexeddb_entries", "urls", "emails")),
    "safari_cache": ReingestFixture(cache, ("urls", "extraction_warnings")),
    "safari_favicons": ReingestFixture(favicons, ("favicons", "urls")),
}
