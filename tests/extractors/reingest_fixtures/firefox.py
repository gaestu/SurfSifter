"""Re-ingestion fixtures of the Firefox and Tor extractors (#132)."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import lz4.block

from ._base import RUN_ID, TIMESTAMP, ReingestFixture, write_manifest

PROFILE = "abc.default-release"
LOGICAL = "Users/A/AppData/Roaming/Mozilla/Firefox/Profiles/" + PROFILE + "/"


def _entry(path: Path, artifact_type: str, **extra) -> dict:
    # Paths relative to the output folder, as the extractors write them (#174)
    entry = {
        "extracted_path": path.name,
        "local_path": path.name,
        "logical_path": LOGICAL + path.name,
        "browser": "firefox",
        "profile": PROFILE,
        "partition_index": 1,
        "fs_type": "NTFS",
        "md5": "0" * 32,
        "sha256": "0" * 64,
        "file_size_bytes": path.stat().st_size,
        "size_bytes": path.stat().st_size,
        "success": True,
        "copy_status": "ok",
        "artifact_type": artifact_type,
    }
    entry.update(extra)
    return entry


def _places(db: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db)
    conn.executescript("""
    CREATE TABLE moz_places (id INTEGER PRIMARY KEY, url TEXT NOT NULL, title TEXT,
      visit_count INTEGER DEFAULT 0, typed INTEGER DEFAULT 0, last_visit_date INTEGER,
      frecency INTEGER DEFAULT 0, hidden INTEGER DEFAULT 0, rev_host TEXT, guid TEXT);
    CREATE TABLE moz_historyvisits (id INTEGER PRIMARY KEY, from_visit INTEGER, place_id INTEGER,
      visit_date INTEGER, visit_type INTEGER, session INTEGER);
    CREATE TABLE moz_bookmarks (id INTEGER PRIMARY KEY, type INTEGER, fk INTEGER, parent INTEGER,
      position INTEGER, title TEXT, keyword_id INTEGER, folder_type TEXT, dateAdded INTEGER,
      lastModified INTEGER, guid TEXT, syncStatus INTEGER DEFAULT 0, syncChangeCounter INTEGER DEFAULT 0);
    """)
    return conn


def history(out: Path, mp):
    db = out / "places.sqlite"
    conn = _places(db)
    conn.execute("INSERT INTO moz_places(id,url,title,visit_count,last_visit_date)"
                 " VALUES (1,'https://a.example/','A',2,1700000001000000)")
    conn.execute("INSERT INTO moz_places(id,url,title,visit_count,last_visit_date)"
                 " VALUES (2,'https://b.example/','B',1,1700000002000000)")
    for place_id, visit_date in ((1, 1700000000000000), (1, 1700000001000000), (2, 1700000002000000)):
        conn.execute("INSERT INTO moz_historyvisits(from_visit,place_id,visit_date,visit_type) VALUES (0,?,?,1)",
                     (place_id, visit_date))
    conn.executescript("""
    CREATE TABLE moz_places_metadata_search_queries (id INTEGER PRIMARY KEY, terms TEXT);
    CREATE TABLE moz_places_metadata (id INTEGER PRIMARY KEY, place_id INTEGER, search_query_id INTEGER,
      created_at INTEGER, updated_at INTEGER, total_view_time INTEGER, typing_time INTEGER,
      key_presses INTEGER, scrolling_time INTEGER, scrolling_distance INTEGER, document_type INTEGER);
    INSERT INTO moz_places_metadata_search_queries VALUES (1,'forensic tools');
    INSERT INTO moz_places_metadata(place_id,search_query_id,created_at,total_view_time,typing_time,key_presses)
      VALUES (1,1,1700000000000,10,2,5);  -- milliseconds
    """)
    conn.commit()
    conn.close()
    write_manifest(out, [_entry(db, "history")])


def bookmarks(out: Path, mp):
    db = out / "places.sqlite"
    conn = _places(db)
    conn.execute("INSERT INTO moz_places(id,url,title) VALUES (1,'https://a.example/','A')")
    conn.execute("INSERT INTO moz_places(id,url,title) VALUES (2,'https://b.example/','B')")
    conn.execute("INSERT INTO moz_bookmarks(id,type,parent,title,dateAdded,lastModified,guid)"
                 " VALUES (10,2,0,'Folder',1700000000000000,1700000000000000,'g10')")
    conn.execute("INSERT INTO moz_bookmarks(id,type,fk,parent,position,title,dateAdded,lastModified,guid)"
                 " VALUES (11,1,1,10,0,'A',1700000000000000,1700000000000000,'g11')")
    conn.execute("INSERT INTO moz_bookmarks(id,type,fk,parent,position,title,dateAdded,lastModified,guid)"
                 " VALUES (12,1,2,10,1,'B',1700000000000000,1700000000000000,'g12')")
    conn.commit()
    conn.close()
    write_manifest(out, [_entry(db, "bookmarks", source_type="live")])


def downloads(out: Path, mp):
    db = out / "places.sqlite"
    conn = _places(db)
    conn.executescript("""
    CREATE TABLE moz_anno_attributes (id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE moz_annos (id INTEGER PRIMARY KEY, place_id INTEGER, anno_attribute_id INTEGER,
      content TEXT, flags INTEGER, expiration INTEGER, type INTEGER, dateAdded INTEGER, lastModified INTEGER);
    INSERT INTO moz_anno_attributes VALUES (1,'downloads/destinationFileURI'),(2,'downloads/metaData');
    INSERT INTO moz_places(id,url,title,last_visit_date) VALUES (1,'https://dl.example/f1.zip','f1',1700000000000000);
    INSERT INTO moz_places(id,url,title,last_visit_date) VALUES (2,'https://dl.example/f2.pdf','f2',1700000001000000);
    INSERT INTO moz_annos(place_id,anno_attribute_id,content) VALUES (1,1,'file:///C:/Users/A/Downloads/f1.zip');
    INSERT INTO moz_annos(place_id,anno_attribute_id,content)
      VALUES (1,2,'{"state":1,"endTime":1700000005000,"fileSize":1234}');
    INSERT INTO moz_annos(place_id,anno_attribute_id,content) VALUES (2,1,'file:///C:/Users/A/Downloads/f2.pdf');
    INSERT INTO moz_annos(place_id,anno_attribute_id,content)
      VALUES (2,2,'{"state":1,"endTime":1700000006000,"fileSize":99}');
    """)
    conn.commit()
    conn.close()
    write_manifest(out, [_entry(db, "downloads")])


def cookies(out: Path, mp):
    db = out / "cookies.sqlite"
    conn = sqlite3.connect(db)
    conn.executescript("""
    CREATE TABLE moz_cookies (id INTEGER PRIMARY KEY, originAttributes TEXT NOT NULL DEFAULT '', name TEXT,
      value TEXT, host TEXT, path TEXT, expiry INTEGER, lastAccessed INTEGER, creationTime INTEGER,
      isSecure INTEGER, isHttpOnly INTEGER, inBrowserElement INTEGER DEFAULT 0, sameSite INTEGER DEFAULT 0,
      rawSameSite INTEGER DEFAULT 0, schemeMap INTEGER DEFAULT 0);
    INSERT INTO moz_cookies(name,value,host,path,expiry,lastAccessed,creationTime,isSecure,isHttpOnly)
      VALUES ('sid','abc','.example.com','/',1900000000,1700000000000000,1700000000000000,1,1);
    INSERT INTO moz_cookies(name,value,host,path,expiry,lastAccessed,creationTime,isSecure,isHttpOnly)
      VALUES ('pref','dark','.test.org','/app',1900000000,1700000000000000,1700000000000000,0,0);
    """)
    conn.commit()
    conn.close()
    write_manifest(out, [_entry(db, "cookies")])


def autofill(out: Path, mp):
    db = out / "formhistory.sqlite"
    conn = sqlite3.connect(db)
    conn.executescript("""
    CREATE TABLE moz_formhistory (id INTEGER PRIMARY KEY, fieldname TEXT NOT NULL, value TEXT NOT NULL,
      timesUsed INTEGER DEFAULT 0, firstUsed INTEGER DEFAULT 0, lastUsed INTEGER DEFAULT 0, guid TEXT);
    INSERT INTO moz_formhistory(fieldname,value,timesUsed,firstUsed,lastUsed,guid)
      VALUES ('email','t@example.com',5,1640000000000000,1645000000000000,'g1');
    INSERT INTO moz_formhistory(fieldname,value,timesUsed,firstUsed,lastUsed,guid)
      VALUES ('search','python',2,1640000000000000,1650000000000000,'g2');
    """)
    conn.commit()
    conn.close()
    write_manifest(out, [_entry(db, "autofill", file_type="formhistory")])


PNG_HEADER = bytes([
    0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0, 0, 0, 0x0D, 0x49, 0x48, 0x44, 0x52,
    0, 0, 0, 0x10, 0, 0, 0, 0x10, 8, 2, 0, 0, 0, 0x90, 0x91, 0x68, 0x36,
])


def favicons(out: Path, mp):
    db = out / "favicons.sqlite"
    conn = sqlite3.connect(db)
    conn.executescript("""
    CREATE TABLE moz_icons (id INTEGER PRIMARY KEY, icon_url TEXT, fixed_icon_url_hash INTEGER,
      width INTEGER DEFAULT 16, root INTEGER DEFAULT 0, color INTEGER, expire_ms INTEGER DEFAULT 0, data BLOB);
    CREATE TABLE moz_pages_w_icons (id INTEGER PRIMARY KEY, page_url TEXT, page_url_hash INTEGER);
    CREATE TABLE moz_icons_to_pages (page_id INTEGER, icon_id INTEGER, expire_ms INTEGER);
    """)
    for icon_id, url in ((1, "https://a.example/favicon.ico"), (2, "https://b.example/favicon.ico")):
        conn.execute("INSERT INTO moz_icons(id,icon_url,width,data) VALUES (?,?,?,?)",
                     (icon_id, url, 16 if icon_id == 1 else 64, PNG_HEADER + bytes([icon_id])))
        conn.execute("INSERT INTO moz_pages_w_icons(id,page_url) VALUES (?,?)",
                     (icon_id, url.replace("favicon.ico", "")))
        conn.execute("INSERT INTO moz_icons_to_pages(page_id,icon_id) VALUES (?,?)", (icon_id, icon_id))
    conn.commit()
    conn.close()
    write_manifest(out, [_entry(db, "favicons", source_path=LOGICAL + db.name)])


def permissions(out: Path, mp):
    db = out / "permissions.sqlite"
    conn = sqlite3.connect(db)
    conn.executescript("""
    CREATE TABLE moz_perms (id INTEGER PRIMARY KEY, origin TEXT, type TEXT, permission INTEGER,
      expireType INTEGER, expireTime INTEGER, modificationTime INTEGER,
      unknown_column TEXT);  -- unknown_column gives an extraction warning
    INSERT INTO moz_perms(origin,type,permission,expireType,expireTime,modificationTime)
      VALUES ('https://a.example','geo',1,0,0,1700000000000);
    INSERT INTO moz_perms(origin,type,permission,expireType,expireTime,modificationTime)
      VALUES ('https://b.example','desktop-notification',2,0,0,1700000000000);
    """)
    conn.commit()
    conn.close()
    content_prefs = out / "content-prefs.sqlite"
    conn = sqlite3.connect(content_prefs)
    conn.executescript("""
    CREATE TABLE groups (id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE settings (id INTEGER PRIMARY KEY, name TEXT);
    CREATE TABLE prefs (id INTEGER PRIMARY KEY, groupID INTEGER, settingID INTEGER, value BLOB, timestamp INTEGER);
    INSERT INTO groups VALUES (1,'a.example');
    INSERT INTO settings VALUES (1,'browser.content.full-zoom');
    INSERT INTO prefs(groupID,settingID,value,timestamp) VALUES (1,1,1.5,1700000000);
    """)
    conn.commit()
    conn.close()
    write_manifest(out, [
        _entry(db, "permissions", file_type="permissions_sqlite"),
        _entry(content_prefs, "permissions", file_type="content_prefs_sqlite"),
    ])


def sync_data(out: Path, mp):
    path = out / "signedInUser.json"
    path.write_text(json.dumps({"version": 1, "accountData": {
        "email": "a@example.com", "uid": "uid123", "displayName": "A", "verified": True,
        "sessionToken": "x", "keyFetchToken": "y",
        "device": {"id": "dev1", "name": "Laptop", "type": "desktop",
                   "availableCommands": {"https://identity.mozilla.com/cmd/open-uri": "z"}},
    }}))
    write_manifest(out, [_entry(path, "sync_data")])


def transport_security(out: Path, mp):
    path = out / "SiteSecurityServiceState.txt"
    # The last line has too few fields: an extraction warning
    path.write_text("a.example:HSTS\t0\t19000\t1893456000000,1,0\nb.example:HSTS\t0\t19001\t1893456000000,1,1\n"
                    "broken line\n")
    write_manifest(out, [_entry(path, "transport_security")])


def config(out: Path, mp):
    path = out / "prefs.js"
    path.write_text('user_pref("browser.startup.homepage", "https://example.org");\n'
                    'user_pref("browser.startup.page", 3);\nuser_pref("network.proxy.type", 1);\n'
                    # Not a preference statement: an extraction warning
                    'unknown_statement("x", 1);\n')
    search = out / "search.json.mozlz4"
    search.write_bytes(b"mozLz40\x00" + lz4.block.compress(json.dumps({
        "version": 14,
        "engines": [
            {"id": "google", "_name": "Google", "_isConfigEngine": True, "_metaData": {}},
            {"id": "1", "_name": "Case", "_loadPath": "[user]", "_metaData": {},
             "_urls": [{"template": "https://a.example/?q={searchTerms}"}]},
        ],
        "metaData": {"appDefaultEngineId": "google"},
    }).encode()))
    write_manifest(out, [
        _entry(path, "config", file_type="prefs_js"),
        _entry(search, "config", file_type="search_json"),
    ])


def profiles(out: Path, mp):
    ini = out / "profiles.ini"
    ini.write_text(
        "[Install308046B0AF4A39CB]\nDefault=Profiles/abc.default-release\nLocked=1\n\n"
        "[Profile1]\nName=old\nIsRelative=1\nPath=Profiles/gone.old\nDefault=1\n\n"
        "[Profile0]\nName=default-release\nIsRelative=1\nPath=Profiles/abc.default-release\n\n"
        "[General]\nStartWithLastProfile=1\nVersion=2\n"
    )
    compatibility = out / "compatibility.ini"
    compatibility.write_text(
        "[Compatibility]\nLastVersion=128.0_20240704121409/20240704121409\nLastOSABI=WINNT_x86_64-msvc\n"
    )
    containers = out / "containers.json"
    containers.write_text(json.dumps({"version": 5, "lastUserContextId": 6, "identities": [
        {"userContextId": 1, "public": True, "icon": "fingerprint", "color": "blue", "l10nId": "user-context-personal"},
        {"userContextId": 6, "public": True, "icon": "circle", "color": "red", "name": "Case"},
    ]}))
    beside = LOGICAL.split("Profiles/")[0]
    write_manifest(
        out,
        [
            _entry(ini, "profiles", file_type="profiles_ini", profile=None, logical_path=beside + "profiles.ini"),
            _entry(compatibility, "profiles", file_type="compatibility_ini"),
            _entry(containers, "profiles", file_type="containers_json"),
        ],
        profile_folders=[
            {"profiles_ini": beside + "profiles.ini", "profiles_ini_partition": 1, "section": section,
             "browser": "firefox", "state": state, "folder": folder, "partition_index": 1, "note": None}
            for section, state, folder in (
                ("Profile0", "default", LOGICAL.rstrip("/")),
                # Its warning is a row too
                ("Profile1", "not_found", beside + "Profiles/gone.old"),
            )
        ],
    )


def sessions(out: Path, mp):
    import lz4.block

    data = {"windows": [{"selected": 1, "tabs": [
        {"index": 2, "lastAccessed": 1700000000000, "entries": [
            {"url": "https://a.example/", "title": "A", "lastAccessed": 1700000000000},
            {"url": "https://a.example/2", "title": "A2",
             "formdata": {"id": {"q": "secret"}, "xpath": {"//input": "v"}}}]},
        {"index": 1, "pinned": True, "entries": [{"url": "https://b.example/", "title": "B"}]}],
        "_closedTabs": [{"closedAt": 1700000005000,
                         "state": {"index": 1, "entries": [{"url": "https://c.example/", "title": "C"}]}}]}],
        "_closedWindows": [{"closedAt": 1700000006000,
                            "tabs": [{"index": 1, "entries": [{"url": "https://d.example/", "title": "D"}]}]}]}
    path = out / "sessionstore.jsonlz4"
    path.write_bytes(b"mozLz40\x00" + lz4.block.compress(json.dumps(data).encode()))
    write_manifest(out, [_entry(path, "sessions", file_type="sessionstore_jsonlz4")])


JWT = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.c2lnbmF0dXJlc2lnbmF0dXJl"


def browser_storage(out: Path, mp):
    local_storage = out / "data.sqlite"
    conn = sqlite3.connect(local_storage)
    conn.executescript("""
    CREATE TABLE database (origin TEXT, usage INTEGER, last_vacuum_time INTEGER, last_analyze_time INTEGER,
      last_vacuum_size INTEGER);
    CREATE TABLE data (key TEXT PRIMARY KEY, utf16_length INTEGER, conversion_type INTEGER,
      compression_type INTEGER, last_access_time INTEGER, value BLOB);
    INSERT INTO database(origin) VALUES ('https://a.example');
    """)
    for key, value in (("token", JWT), ("email", "anna@mail.test"), ("link", "https://tracker.example/path"),
                       ("plain", "hello")):
        conn.execute("INSERT INTO data VALUES (?,?,1,0,1700000000000000,?)", (key, len(value), value.encode()))
    conn.commit()
    conn.close()
    webappsstore = out / "webappsstore.sqlite"
    conn = sqlite3.connect(webappsstore)
    conn.executescript("""
    CREATE TABLE webappsstore2 (originAttributes TEXT, originKey TEXT, scope TEXT, key TEXT, value TEXT);
    INSERT INTO webappsstore2 VALUES ('','','moc.elpmaxe.:https:443','k1','v1 https://legacy.example/');
    INSERT INTO webappsstore2 VALUES ('','','moc.elpmaxe.:https:443','k2','v2');
    """)
    conn.commit()
    conn.close()
    indexeddb = out / "idb.sqlite"
    conn = sqlite3.connect(indexeddb)
    conn.executescript("""
    CREATE TABLE database (name TEXT PRIMARY KEY, origin TEXT, version INTEGER, last_vacuum_time INTEGER,
      last_analyze_time INTEGER, last_vacuum_size INTEGER);
    CREATE TABLE object_store (id INTEGER PRIMARY KEY, auto_increment INTEGER, name TEXT, key_path TEXT);
    CREATE TABLE object_data (object_store_id INTEGER, key BLOB, index_data_values BLOB, file_ids TEXT, data BLOB);
    CREATE TABLE index_data (index_id INTEGER, value BLOB, object_data_key BLOB, object_store_id INTEGER,
      value_locale BLOB, unknown_column TEXT);  -- unknown_column gives an extraction warning
    CREATE TABLE unique_index_data (index_id INTEGER, value BLOB, object_store_id INTEGER, object_data_key BLOB,
      value_locale BLOB);
    CREATE TABLE object_store_index (id INTEGER PRIMARY KEY, object_store_id INTEGER, name TEXT, key_path TEXT,
      unique_index INTEGER, multientry INTEGER, locale TEXT, is_auto_locale BOOLEAN);
    INSERT INTO database(name,origin,version) VALUES ('mydb','https://a.example',1);
    INSERT INTO object_store_index VALUES (7,1,'by_name','name',0,0,NULL,0);
    INSERT INTO index_data VALUES (7,X'306F626E66','k1',1,NULL,NULL);
    INSERT INTO object_store(id,name) VALUES (1,'store1');
    INSERT INTO object_data(object_store_id,key,data) VALUES (1,'k1',CAST('{"u":"https://idb.example/"}' AS BLOB));
    INSERT INTO object_data(object_store_id,key,data) VALUES (1,'k2',CAST('second' AS BLOB));
    """)
    conn.commit()
    conn.close()

    def location(path, storage_type, storage_format, origin):
        return _entry(path, "storage", storage_type=storage_type, storage_format=storage_format, origin=origin)

    (out / "manifest.json").write_text(json.dumps({
        "run_id": RUN_ID, "status": "ok", "extraction_timestamp_utc": TIMESTAMP, "config": {"excerpt_size": 4096},
        "storage_locations": [
            location(local_storage, "local_storage", "modern_ls", "https://a.example"),
            location(webappsstore, "local_storage", "webappsstore", ""),
            location(indexeddb, "indexeddb", "sqlite", "https://a.example"),
        ],
    }))


def extensions(out: Path, mp):
    extensions_json = out / "extensions.json"
    extensions_json.write_text(json.dumps({"schemaVersion": 35, "addons": [
        {"id": "ublock0@raymondhill.net", "type": "extension", "version": "1.50", "active": True,
         "signedState": 2, "installDate": 1700000000000, "updateDate": 1700000001000,
         "defaultLocale": {"name": "uBlock Origin", "description": "blocker", "creator": "R"},
         "permissions": ["tabs", "<all_urls>"]},
        {"id": "other@example.com", "type": "extension", "version": "2.0", "active": False,
         "defaultLocale": {"name": "Other"}, "permissions": []},
    ]}))
    addons_json = out / "addons.json"
    addons_json.write_text(json.dumps({"addons": [{
        "id": "ublock0@raymondhill.net", "sourceURI": "https://addons.mozilla.org/x.xpi",
        "amoListingURL": "https://addons.mozilla.org/en-US/firefox/addon/ublock-origin/",
    }]}))
    write_manifest(out, [
        _entry(extensions_json, "extensions", filename="extensions.json"),
        _entry(addons_json, "extensions", filename="addons.json"),
    ], extractor="firefox_extensions", xpi_files=[])


def tor_state(out: Path, mp):
    torrc = out / "torrc"
    torrc.write_text("SocksPort 9150\nControlPort 9151\nCookieAuthentication 1\nDataDirectory /x/Data/Tor\n")
    state = out / "state"
    state.write_text(
        "# Tor state file\nTorVersion Tor 0.4.8.9\nLastWritten 2026-01-01 00:00:00\n"
        "Guard in=default rsa_id=0123456789ABCDEF0123456789ABCDEF01234567 nickname=Guard1 "
        "sampled_on=2025-12-01T00:00:00 sampled_by=0.4.8.9 listed=1\n"
        "BWHistoryReadEnds 2026-01-01 00:00:00\n"
    )
    write_manifest(out, [
        _entry(torrc, "tor_state", browser="tor-browser", file_type="torrc"),
        _entry(state, "tor_state", browser="tor-browser", file_type="state"),
    ])


def cache(out: Path, mp, *, run_id=None):
    """A live script entry, a PNG entry and the cache index, in a folder named
    after the run, as the extraction writes them."""
    from tests.extractors.browser.firefox import test_cache_deleted as helpers

    run_id = run_id or helpers.RUN_ID
    image_key = ":http://img.example/pic.png"
    entries = [
        (helpers.manifest_entry(helpers.entry_path(helpers.KEY_LIVE)), helpers.entry_bytes(helpers.KEY_LIVE)),
        (helpers.manifest_entry(helpers.entry_path(image_key)),
         helpers.entry_bytes(image_key, body=helpers.png_bytes(), content_type="image/png")),
        (helpers.manifest_entry(f"{helpers.CACHE2}/index", artifact_type="cache_index"),
         helpers.index_bytes([helpers.entry_name(helpers.KEY_LIVE), helpers.entry_name(image_key)])),
    ]
    run_dir = out / run_id
    run_dir.mkdir(parents=True)
    for entry, content in entries:
        entry.update({"browser": "firefox", "profile": PROFILE})
        (run_dir / entry["extracted_path"]).write_bytes(content)
    (run_dir / "manifest.json").write_text(json.dumps({
        "status": "ok", "run_id": run_id, "extraction_timestamp_utc": TIMESTAMP,
        "files": [entry for entry, _ in entries],
    }))


FIXTURES = {
    "firefox_history": ReingestFixture(history, ("browser_history", "browser_search_terms", "urls")),
    "firefox_bookmarks": ReingestFixture(bookmarks, ("bookmarks", "urls")),
    "firefox_downloads": ReingestFixture(downloads, ("browser_downloads", "urls")),
    "firefox_cookies": ReingestFixture(cookies, ("cookies",)),
    "firefox_autofill": ReingestFixture(autofill, ("autofill",)),
    "firefox_favicons": ReingestFixture(favicons, ("favicons", "urls")),
    "firefox_permissions": ReingestFixture(permissions, ("site_permissions", "extraction_warnings")),
    "firefox_sync_data": ReingestFixture(sync_data, ("sync_data",)),
    "firefox_transport_security": ReingestFixture(transport_security, ("hsts_entries", "extraction_warnings")),
    "firefox_config": ReingestFixture(config, ("browser_config", "extraction_warnings")),
    "firefox_profiles": ReingestFixture(
        profiles, ("firefox_profiles", "firefox_installs", "firefox_containers", "extraction_warnings"),
    ),
    "firefox_sessions": ReingestFixture(sessions, ("session_tabs", "urls")),
    "firefox_browser_storage": ReingestFixture(
        browser_storage,
        ("local_storage", "indexeddb_databases", "indexeddb_entries", "urls", "emails", "storage_tokens",
         "browser_cache_inventory", "extraction_warnings"),
    ),
    "firefox_extensions": ReingestFixture(extensions, ("browser_extensions",)),
    "tor_state": ReingestFixture(tor_state, ("tor_state", "extraction_warnings")),
    "cache_firefox": ReingestFixture(cache, ("urls", "firefox_cache_index")),
}
