"""Re-ingestion fixtures of the Chromium extractors (#132)."""
from __future__ import annotations

import io
import json
import sqlite3
import struct
from pathlib import Path

from ._base import RUN_ID, TIMESTAMP, ReingestFixture, write_manifest

WEBKIT = 13300000000000000  # WebKit microseconds
PROFILE_DIR = "C:/Users/A/AppData/Local/Google/Chrome/User Data/Default"


def _entry(path: Path, logical=None, **extra) -> dict:
    # Paths of the copies are relative to the output folder (#174); a copy
    # in a run folder gives them in ``extra``
    entry = {
        "extracted_path": path.name,
        "local_filename": path.name,
        "local_path": path.name,
        "logical_path": logical or f"{PROFILE_DIR}/{path.name}",
        "source_path": logical or f"{PROFILE_DIR}/{path.name}",
        "browser": "chrome",
        "profile": "Default",
        "partition_index": 1,
        "fs_type": "NTFS",
        "md5": "0" * 32,
        "sha256": "0" * 64,
        "file_size_bytes": path.stat().st_size,
        "size_bytes": path.stat().st_size,
        "success": True,
        "copy_status": "ok",
    }
    entry.update(extra)
    return entry


def _db(path: Path, sql: str, *rows) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(sql)
    for statement, args in rows:
        conn.execute(statement, args)
    conn.commit()
    conn.close()


def history(out: Path, mp):
    db = out / "History"
    _db(
        db,
        """
        CREATE TABLE urls (id INTEGER PRIMARY KEY, url TEXT, title TEXT, visit_count INTEGER DEFAULT 0,
            typed_count INTEGER DEFAULT 0, last_visit_time INTEGER DEFAULT 0, hidden INTEGER DEFAULT 0);
        CREATE TABLE visits (id INTEGER PRIMARY KEY, url INTEGER, visit_time INTEGER, from_visit INTEGER DEFAULT 0,
            transition INTEGER DEFAULT 0, visit_duration INTEGER DEFAULT 0);
        CREATE TABLE keyword_search_terms (keyword_id INTEGER, url_id INTEGER, term TEXT, normalized_term TEXT);
        """,
        ("INSERT INTO urls VALUES (1,'https://a.example/search?q=cats','A',2,1,?,0)", (WEBKIT + 2000000,)),
        ("INSERT INTO urls VALUES (2,'https://b.example/','B',1,0,?,0)", (WEBKIT + 3000000,)),
        ("INSERT INTO visits VALUES (1,1,?,0,805306368,1000000)", (WEBKIT + 1000000,)),
        ("INSERT INTO visits VALUES (2,1,?,1,0,0)", (WEBKIT + 2000000,)),
        ("INSERT INTO visits VALUES (3,2,?,0,0,0)", (WEBKIT + 3000000,)),
        ("INSERT INTO keyword_search_terms VALUES (2,1,'cats','cats')", ()),
    )
    write_manifest(out, [_entry(db, artifact_type="history")])


def bookmarks(out: Path, mp, *, run_id=RUN_ID):
    path = out / "Bookmarks"
    path.write_text(json.dumps({"roots": {
        "bookmark_bar": {"type": "folder", "id": "1", "name": "Bookmarks bar", "date_added": str(WEBKIT), "children": [
            {"type": "url", "id": "5", "name": "Ex", "url": "https://bm1.example/", "date_added": str(WEBKIT)},
            {"type": "folder", "id": "6", "name": "F", "date_added": str(WEBKIT), "children": [
                {"type": "url", "id": "7", "name": "Ex2", "url": "https://bm2.example/", "date_added": str(WEBKIT)}]},
        ]},
        "other": {"type": "folder", "id": "2", "name": "Other", "children": []},
        "synced": {"type": "folder", "id": "3", "name": "Mobile", "children": []},
    }}))
    write_manifest(out, [_entry(path, artifact_type="bookmarks")], run_id=run_id)


def downloads(out: Path, mp, *, run_id=RUN_ID):
    db = out / "History_dl"
    insert = (
        "INSERT INTO downloads (id,guid,current_path,target_path,start_time,received_bytes,total_bytes,state,"
        "danger_type,end_time,opened,last_access_time,referrer,tab_url,tab_referrer_url,mime_type,"
        "original_mime_type) VALUES "
    )
    _db(
        db,
        """
        CREATE TABLE downloads (id INTEGER PRIMARY KEY, guid TEXT, current_path TEXT, target_path TEXT,
            start_time INTEGER, received_bytes INTEGER, total_bytes INTEGER, state INTEGER, danger_type INTEGER,
            interrupt_reason INTEGER, hash BLOB, end_time INTEGER, opened INTEGER, last_access_time INTEGER,
            transient INTEGER, referrer TEXT, site_url TEXT, tab_url TEXT, tab_referrer_url TEXT, http_method TEXT,
            by_ext_id TEXT, by_ext_name TEXT, etag TEXT, last_modified TEXT, mime_type TEXT, original_mime_type TEXT);
        CREATE TABLE downloads_url_chains (id INTEGER, chain_index INTEGER, url TEXT);
        """,
        (insert + "(1,'g1','C:/d/a.zip','C:/d/a.zip',?,10,10,1,0,?,0,0,'https://r.example/',"
         "'https://t.example/','','application/zip','application/zip')", (WEBKIT, WEBKIT + 5000000)),
        ("INSERT INTO downloads_url_chains VALUES (1,0,'https://dl.example/a.zip')", ()),
        (insert + "(2,'g2','C:/d/b.exe','C:/d/b.exe',?,10,10,1,1,?,0,0,'','','','a/b','a/b')",
         (WEBKIT + 1, WEBKIT + 5000000)),
        ("INSERT INTO downloads_url_chains VALUES (2,0,'https://dl.example/b.exe')", ()),
    )
    write_manifest(out, [_entry(db, logical=f"{PROFILE_DIR}/History", artifact_type="downloads")], run_id=run_id)


def cookies(out: Path, mp, *, run_id=RUN_ID):
    db = out / "Cookies"
    _db(db, """
    CREATE TABLE cookies (host_key TEXT NOT NULL, name TEXT NOT NULL, value TEXT, path TEXT NOT NULL,
        creation_utc INTEGER NOT NULL, expires_utc INTEGER NOT NULL, last_access_utc INTEGER NOT NULL,
        is_secure INTEGER NOT NULL, is_httponly INTEGER NOT NULL, samesite INTEGER NOT NULL DEFAULT -1,
        is_persistent INTEGER NOT NULL DEFAULT 1, has_expires INTEGER NOT NULL DEFAULT 1,
        priority INTEGER NOT NULL DEFAULT 1, encrypted_value BLOB);
    INSERT INTO cookies VALUES ('.google.com','NID','abc','/',13350000000000000,13400000000000000,
        13350000000000000,1,1,1,1,1,1,NULL);
    INSERT INTO cookies VALUES ('.example.com','s','','/',13300000000000000,13350000000000000,
        13320000000000000,0,0,2,0,0,0,X'763130001234');
    """)
    write_manifest(out, [_entry(db, artifact_type="cookies")], run_id=run_id)


def autofill(out: Path, mp):
    web_data = out / "Web Data"
    _db(web_data, """
    CREATE TABLE autofill (name TEXT NOT NULL, value TEXT NOT NULL, date_created INTEGER DEFAULT 0,
        date_last_used INTEGER DEFAULT 0, count INTEGER DEFAULT 1);
    CREATE TABLE autofill_profiles (guid TEXT NOT NULL, company_name TEXT DEFAULT '', street_address TEXT DEFAULT '',
        city TEXT DEFAULT '', state TEXT DEFAULT '', zipcode TEXT DEFAULT '', country_code TEXT DEFAULT '',
        date_modified INTEGER DEFAULT 0);
    CREATE TABLE credit_cards (guid VARCHAR PRIMARY KEY, name_on_card VARCHAR, expiration_month INTEGER,
        expiration_year INTEGER, card_number_encrypted BLOB, date_modified INTEGER NOT NULL DEFAULT 0,
        origin VARCHAR DEFAULT '', use_count INTEGER NOT NULL DEFAULT 0, use_date INTEGER NOT NULL DEFAULT 0,
        billing_address_id VARCHAR, nickname VARCHAR);
    CREATE TABLE keywords (id INTEGER PRIMARY KEY, short_name TEXT, keyword TEXT, favicon_url TEXT, url TEXT,
        date_created INTEGER DEFAULT 0, last_modified INTEGER DEFAULT 0);
    INSERT INTO autofill VALUES ('email','t@example.com',13300000000000000,13300000000000000,5);
    INSERT INTO autofill VALUES ('phone','555',13300000000000000,13300000000000000,3);
    INSERT INTO autofill_profiles (guid,company_name,street_address,city,state,zipcode,country_code,date_modified)
        VALUES ('g1','Corp','1 Main','Town','CA','1','US',13300000000000000);
    INSERT INTO keywords (id,short_name,keyword,url)
        VALUES (2,'Search','srch.example','https://srch.example/?q={searchTerms}');
    """)
    login_data = out / "Login Data"
    _db(login_data, """
    CREATE TABLE logins (origin_url TEXT NOT NULL, action_url TEXT, username_element TEXT, username_value TEXT,
        password_element TEXT, password_value BLOB, signon_realm TEXT NOT NULL, date_created INTEGER DEFAULT 0,
        date_last_used INTEGER DEFAULT 0, date_password_modified INTEGER DEFAULT 0, times_used INTEGER DEFAULT 0,
        blacklisted_by_user INTEGER DEFAULT 0);
    INSERT INTO logins (origin_url,action_url,username_element,username_value,password_element,password_value,
        signon_realm,date_created,date_last_used,date_password_modified,times_used)
        VALUES ('https://example.com/login','https://example.com/auth','user','testuser','pass',X'0102030405',
        'https://example.com/',13300000000000000,13300000000000000,13300000000000000,10);
    """)
    write_manifest(out, [
        _entry(web_data, file_type="web_data", artifact_type="autofill_web_data"),
        _entry(login_data, file_type="login_data", artifact_type="autofill_login_data"),
    ])


def favicons(out: Path, mp):
    db = out / "Favicons"
    _db(db, """
    CREATE TABLE favicons (id INTEGER PRIMARY KEY, url TEXT NOT NULL, icon_type INTEGER DEFAULT 1);
    CREATE TABLE favicon_bitmaps (id INTEGER PRIMARY KEY, icon_id INTEGER NOT NULL, last_updated INTEGER DEFAULT 0,
        image_data BLOB, width INTEGER DEFAULT 16, height INTEGER DEFAULT 16);
    CREATE TABLE icon_mapping (id INTEGER PRIMARY KEY, page_url TEXT NOT NULL, icon_id INTEGER NOT NULL);
    INSERT INTO favicons (id,url) VALUES (1,'https://fav.example/favicon.ico');
    INSERT INTO favicon_bitmaps (id,icon_id,last_updated,image_data)
        VALUES (1,1,13355376000000000,X'89504e470d0a1a0a0000');
    INSERT INTO icon_mapping (page_url,icon_id) VALUES ('https://fav.example/',1);
    """)
    top_sites = out / "Top Sites"
    _db(top_sites, """
    CREATE TABLE top_sites (url TEXT NOT NULL, title TEXT, url_rank INTEGER);
    INSERT INTO top_sites VALUES ('https://top.example/','Top',0);
    """)
    write_manifest(out, [_entry(db, artifact_type="favicons"), _entry(top_sites, artifact_type="top_sites")])


def media_history(out: Path, mp):
    db = out / "Media History"
    _db(db, """
    CREATE TABLE origin (id INTEGER PRIMARY KEY, origin TEXT NOT NULL);
    INSERT INTO origin VALUES (7,'https://video.example');
    CREATE TABLE playback (id INTEGER PRIMARY KEY, origin_id INTEGER, url TEXT NOT NULL, watch_time_s REAL,
        has_video INTEGER, has_audio INTEGER, last_updated_time_s INTEGER);
    INSERT INTO playback VALUES (1,7,'https://video.example/watch?v=1',42.5,1,1,13300000000);
    CREATE TABLE playbackSession (id INTEGER PRIMARY KEY, origin_id INTEGER, url TEXT, duration_ms INTEGER,
        position_ms INTEGER, title TEXT, artist TEXT, album TEXT, source_title TEXT, last_updated_time_s INTEGER);
    INSERT INTO playbackSession VALUES (1,7,'https://video.example/s',1000,10,'T','A','Al','S',13300000000);
    CREATE TABLE mediaImage (id INTEGER PRIMARY KEY, url TEXT, src_url TEXT, mime_type TEXT, data BLOB);
    """, ("INSERT INTO mediaImage VALUES (1,'https://video.example/art.png','https://video.example/art.png',"
          "'image/png',?)", (_png(),)))
    write_manifest(out, [_entry(db, artifact_type="media_history")])


def _png() -> bytes:
    """A 2x2 PNG: album art of Media History, stored as a file and an images row."""
    from PIL import Image

    buffer = io.BytesIO()
    Image.new("RGB", (2, 2), (200, 10, 10)).save(buffer, format="PNG")
    return buffer.getvalue()


PREFERENCES = {
    "profile": {
        "name": "Person 1",
        "exit_type": "Normal",
        "content_settings": {"exceptions": {
            "notifications": {"https://example.com,*": {"setting": 1, "last_modified": str(WEBKIT)},
                              "https://blocked.com,*": {"setting": 2}},
            "geolocation": {"https://maps.google.com,*": {"setting": 1}},
            "site_engagement": {"https://eng.example:443,*": {"last_modified": str(WEBKIT), "setting": {
                "rawScore": 12.5, "pointsAddedToday": 1.0, "lastEngagementTime": str(WEBKIT),
                "lastShortcutLaunchTime": str(WEBKIT), "hasHighScore": False}}},
            "media_engagement": {"https://med.example:443,*": {"last_modified": str(WEBKIT), "setting": {
                "mediaPlaybacks": 3, "visits": 5, "lastMediaPlaybackTime": WEBKIT, "hasHighScore": True}}},
        }},
    },
    "homepage": "https://home.example/",
    "session": {"startup_urls": ["https://start.example/"]},
    # The two places of one setting disagree: a warning of Browser Config
    "extensions": {"ui": {"developer_mode": True}, "developer_mode": False},
    "download": {"default_directory": "C:/dl"},
    "account_info": [{"account_id": "acc1", "email": "u@example.com", "full_name": "U", "gaia": "123"}],
    "sync": {"has_setup_completed": True, "bookmarks": True,
             "devices": {"dev1": {"name": "Phone", "type": "phone", "os": "android"}}},
    "signin": {"allowed": True},
}


def _preferences(out: Path) -> Path:
    path = out / "Preferences"
    path.write_text(json.dumps(PREFERENCES))
    return path


def _preferences_run(artifact_type: str):
    def build(out: Path, mp):
        write_manifest(out, [_entry(_preferences(out), artifact_type=artifact_type)])
    return build


def config(out: Path, mp):
    preferences = _preferences(out)
    local_state = out / "Local State"
    local_state.write_text(json.dumps({
        "profile": {"last_used": "Default", "last_active_profiles": ["Default"],
                    "info_cache": {"Default": {"name": "P"}}},
        "dns_over_https": {"mode": "automatic"},
    }))
    write_manifest(out, [
        _entry(preferences, file_type="preferences", artifact_type="config"),
        _entry(local_state, logical="C:/Users/A/AppData/Local/Google/Chrome/User Data/Local State",
               file_type="local_state", artifact_type="config", profile=None),
    ])


def transport_security(out: Path, mp):
    path = out / "TransportSecurity"
    # The unknown top-level key gives an extraction warning
    path.write_text(json.dumps({"version": 2, "unknown_key": 1, "sts": [
        {"host": "aGFzaGVkMQ==", "sts_observed": 1700000000.0, "expiry": 1731536000.0,
         "mode": "force-https", "sts_include_subdomains": True},
        {"host": "aGFzaGVkMg==", "sts_observed": 1700000001.0, "expiry": 1731536001.0,
         "mode": "force-https", "sts_include_subdomains": False},
    ]}))
    write_manifest(out, [_entry(path, artifact_type="transport_security")])


def _snss_command(command_id: int, payload: bytes) -> bytes:
    return struct.pack("<HB", len(payload) + 1, command_id) + payload


def _pickle_string(value: str) -> bytes:
    data = value.encode()
    data = struct.pack("<I", len(data)) + data
    return data + b"\0" * ((4 - len(data) % 4) % 4)


def _pickle_string16(value: str) -> bytes:
    data = value.encode("utf-16-le")
    data = struct.pack("<I", len(data) // 2) + data
    return data + b"\0" * ((4 - len(data) % 4) % 4)


def sessions(out: Path, mp):
    def navigation(tab, index, url, title):
        return _snss_command(6, (
            struct.pack("<ii", 0, tab) + struct.pack("<i", index) + _pickle_string(url)
            + _pickle_string16(title) + _pickle_string("") + struct.pack("<i", 0)
        ))

    data = struct.pack("<II", 0x53534E53, 1)
    data += _snss_command(0, struct.pack("<ii", 1, 10))
    data += navigation(10, 0, "https://sess1.example/", "S1")
    data += navigation(10, 1, "https://sess2.example/", "S2")
    data += _snss_command(7, struct.pack("<ii", 10, 1))
    path = out / "Session_13300000000000000"
    path.write_bytes(data)
    write_manifest(out, [_entry(path, artifact_type="sessions")])


def _varint(number: int) -> bytes:
    out = b""
    while True:
        byte = number & 0x7F
        number >>= 7
        out += bytes([byte | (0x80 if number else 0)])
        if not number:
            return out


def _leveldb_log(path: Path, puts, sequence: int = 1) -> None:
    batch = struct.pack("<QI", sequence, len(puts))
    for key, value in puts:
        batch += b"\x01" + _varint(len(key)) + key + _varint(len(value)) + value
    path.write_bytes(struct.pack("<IHB", 0, len(batch), 1) + batch)


def browser_storage(out: Path, mp):
    from ccl_chromium_reader.ccl_chromium_indexeddb import IndexedDb
    from PIL import Image

    local_storage = out / "chrome_Default_p1_aaa_local_storage"
    local_storage.mkdir()
    _leveldb_log(local_storage / "000003.log", [
        (b"_https://ls.example\x00\x01key1", b"\x01value1"),
        (b"_https://ls.example\x00\x01key2", b"\x01value2"),
        (b"_https://ls2.example\x00\x01k", b"\x01v"),
    ])
    session_storage = out / "chrome_Default_p1_bbb_session_storage"
    session_storage.mkdir()
    _leveldb_log(session_storage / "000003.log", [
        (b"namespace-guid1-https://ss.example", b"7"),
        (b"map-7-skey", "svalue".encode("utf-16-le")),
        (b"map-7-skey2", "svalue2".encode("utf-16-le")),
    ])
    # IndexedDB: one origin, one database, one object store, three records;
    # the third holds an image (an ArrayBuffer with a PNG)
    indexeddb_root = out / "chrome_Default_p1_ccc_indexeddb"
    indexeddb = indexeddb_root / "https_idb.example_0.indexeddb.leveldb"
    indexeddb.mkdir(parents=True)

    def utf16(text):
        return _varint(len(text)) + text.encode("utf-16-be")

    def v8_string(text):
        return b"\xff\x0f" + b"\x22" + _varint(len(text)) + text.encode()

    puts = [
        (b"\x00\x00\x00\x00\x00", b"\x05"),
        (b"\x00\x00\x00\x00\x01", b"\x01"),
        (b"\x00\x00\x00\x00\xc9" + utf16("https_idb.example_0") + utf16("mydb"), b"\x01"),
        (IndexedDb.make_prefix(1, 0, 0, []) + bytes([3]), b"\x01"),
        (IndexedDb.make_prefix(1, 0, 0, [50]) + _varint(1) + bytes([0]), "store1".encode("utf-16-be")),
    ]
    for key, text in (("k1", "value one"), ("k2", "value two")):
        encoded_key = b"\x01" + _varint(len(key)) + key.encode("utf-16-be")
        puts.append((IndexedDb.make_prefix(1, 1, 1, []) + encoded_key, b"\x01" + b"\xff" + _varint(17) + v8_string(text)))
    image_buffer = io.BytesIO()
    Image.new("RGB", (4, 4), (10, 200, 10)).save(image_buffer, "PNG")
    png = image_buffer.getvalue()
    encoded_key = b"\x01" + _varint(3) + "img".encode("utf-16-be")
    puts.append((IndexedDb.make_prefix(1, 1, 1, []) + encoded_key,
                 b"\x01" + b"\xff" + _varint(17) + b"\xff\x0f" + b"B" + _varint(len(png)) + png))
    _leveldb_log(indexeddb / "000003.log", puts)

    def location(name, storage_type, logical_path):
        return {"copy_status": "ok", "browser": "chrome", "profile": "Default", "storage_type": storage_type,
                "logical_path": logical_path, "extracted_path": name, "partition_index": 1, "file_count": 1,
                "failed_count": 0, "total_size": 10}

    write_manifest(out, [], storage_locations=[
        location(local_storage.name, "local_storage", f"{PROFILE_DIR}/Local Storage/leveldb"),
        location(session_storage.name, "session_storage", f"{PROFILE_DIR}/Session Storage"),
        location(indexeddb_root.name, "indexeddb", f"{PROFILE_DIR}/IndexedDB"),
    ], config={"excerpt_size": 4096, "include_deleted": True, "extract_images": True})


def extensions(out: Path, mp):
    entries = []
    for index, (extension_id, version) in enumerate((("a" * 32, "1.0"), ("b" * 32, "2.1"))):
        path = f"/Users/A/AppData/Local/Google/Chrome/User Data/Default/Extensions/{extension_id}/{version}/manifest.json"
        entries.append({
            "browser": "chrome", "profile": "Default", "extension_id": extension_id, "version": version,
            "name": f"Ext{index}", "description": "d", "manifest_version": 3,
            "permissions": ["tabs", "webRequest"], "host_permissions": ["<all_urls>"],
            "enabled": 1, "from_webstore": 1, "install_location": 1,
            "source_path": path, "logical_path": path, "partition_index": 1, "fs_type": "NTFS",
        })
    # The warnings of the extraction are kept in the manifest; the ingestion
    # writes them again, since it replaces the extractor's warnings (#155)
    extraction_warnings = [{
        "run_id": RUN_ID, "extractor_name": "chromium_extensions", "warning_type": "json_unknown_key",
        "severity": "info", "category": "json", "artifact_type": "extensions",
        "source_file": "manifest.json", "item_name": "new_manifest_key", "item_value": "1",
        "context_json": {"extension_id": "a" * 32},
    }]
    write_manifest(out, [], extensions=entries, extraction_warnings=extraction_warnings)


def embedded_artifacts(out: Path, mp):
    path = out / "debug.log"
    path.write_text(
        '[0607/155418:INFO:CONSOLE(3)] "Loading https://emb1.example/api/data from cache", '
        "source: https://emb2.example/main.js (1)\n"
        "[0607/155419:WARNING:net.cc(9)] request to https://emb3.example/x failed\n"
    )
    write_manifest(out, [{"extracted_path": path.name, "logical_path": "C:/App/debug.log",
                          "partition_index": 1, "copy_status": "ok"}])


def _simple_cache_entry(url: str, body: bytes, headers: bytes) -> bytes:
    key = url.encode()
    header = struct.pack("<QIIII", 0xfcfb6d1ba7725c30, 5, len(key), 0, 0)
    eof1 = struct.pack("<QIIII", 0xf4fa6f45970d41d8, 0, 0, len(body), 0)
    eof0 = struct.pack("<QIIII", 0xf4fa6f45970d41d8, 0, 0, len(headers), 0)
    return header + key + body + eof1 + headers + eof0


def _blockfile_cache(cache_dir: Path, urls) -> None:
    from extractors.browser.chromium.cache.blockfile import BLOCKFILE_BLOCK_MAGIC, BLOCKFILE_INDEX_MAGIC

    cache_dir.mkdir(parents=True, exist_ok=True)
    table_len = max(16, len(urls) * 2)
    index_data = bytearray(256 + table_len * 4)
    struct.pack_into("<I", index_data, 0, BLOCKFILE_INDEX_MAGIC)
    struct.pack_into("<I", index_data, 4, 0x20001)
    struct.pack_into("<i", index_data, 8, len(urls))
    struct.pack_into("<i", index_data, 28, table_len)
    data_header = bytearray(8192)
    struct.pack_into("<I", data_header, 0, BLOCKFILE_BLOCK_MAGIC)
    entries = bytearray()
    for index, url in enumerate(urls):
        entry = bytearray(256)
        url_hash = (1000 + index * 7919) & 0xFFFFFFFF
        struct.pack_into("<I", entry, 0, url_hash)
        encoded = url.encode()
        struct.pack_into("<i", entry, 32, len(encoded))
        entry[96:96 + len(encoded)] = encoded
        struct.pack_into("<I", index_data, 256 + (url_hash % table_len) * 4, 0xA0010000 + index)
        entries.extend(entry)
    (cache_dir / "index").write_bytes(bytes(index_data))
    (cache_dir / "data_1").write_bytes(bytes(data_header) + bytes(entries))
    (cache_dir / "data_0").write_bytes(bytes(data_header))


def cache(out: Path, mp):
    """One Simple cache folder (an image and a page) and one Blockfile cache."""
    from PIL import Image

    buffer = io.BytesIO()
    Image.new("RGB", (8, 8), (200, 10, 10)).save(buffer, "PNG")
    png = buffer.getvalue()
    run_dir = out / RUN_ID
    simple_dir = run_dir / "chrome_Default_simple"
    simple_dir.mkdir(parents=True)
    headers = b"HTTP/1.1 200 OK\nContent-Type: image/png\n\n"
    files = []
    for index, (url, body) in enumerate((("https://c1.example/a.png", png), ("https://c2.example/page", b"<html></html>"))):
        name = f"{index:016x}_0"
        path = simple_dir / name
        path.write_bytes(_simple_cache_entry(url, body, headers))
        relative = path.relative_to(out).as_posix()
        files.append(_entry(path, extracted_path=relative, local_path=relative, file_type="entry",
                            entry_hash=f"{index:016x}", artifact_type="cache_simple",
                            logical_path=f"{PROFILE_DIR}/Cache/Cache_Data/{name}", forensic_path="",
                            partition_index=0))
    blockfile_dir = run_dir / "chrome_Default_block"
    _blockfile_cache(blockfile_dir, ["https://blk1.example/p1", "https://blk2.example/p2"])
    for name in ("index", "data_0", "data_1"):
        path = blockfile_dir / name
        relative = path.relative_to(out).as_posix()
        files.append(_entry(path, extracted_path=relative, local_path=relative, file_type="block", entry_hash=None,
                            artifact_type="cache_simple", logical_path=f"{PROFILE_DIR}/Cache/Cache_Data/{name}",
                            forensic_path="", partition_index=0))
    (run_dir / "manifest.json").write_text(json.dumps({
        "run_id": RUN_ID, "evidence_id": 1, "extractor": "cache_simple", "status": "ok",
        "extraction_timestamp_utc": TIMESTAMP, "extraction_tool": "t:1", "hash_mode": "extraction",
        "files": files, "notes": [], "statistics": {}, "config": {"browsers": ["chrome"]}, "e01_context": {},
    }))


FIXTURES = {
    "chromium_history": ReingestFixture(history, ("browser_history", "browser_search_terms", "urls")),
    "chromium_bookmarks": ReingestFixture(bookmarks, ("bookmarks", "urls")),
    "chromium_downloads": ReingestFixture(downloads, ("browser_downloads", "urls")),
    "chromium_cookies": ReingestFixture(cookies, ("cookies",)),
    "chromium_autofill": ReingestFixture(autofill, ("autofill", "credentials")),
    "chromium_favicons": ReingestFixture(favicons, ("favicons", "top_sites", "urls")),
    "media_history": ReingestFixture(media_history, ("media_playback", "urls", "images")),
    "chromium_permissions": ReingestFixture(_preferences_run("permissions"), ("site_permissions", "urls")),
    "chromium_site_engagement": ReingestFixture(_preferences_run("site_engagement"), ("site_engagement", "urls")),
    "chromium_sync_data": ReingestFixture(_preferences_run("sync_data"), ("sync_data",)),
    "chromium_config": ReingestFixture(config, ("browser_config", "extraction_warnings")),
    "chromium_transport_security": ReingestFixture(transport_security, ("hsts_entries", "extraction_warnings")),
    "chromium_sessions": ReingestFixture(sessions, ("session_tabs", "urls")),
    "chromium_browser_storage": ReingestFixture(
        browser_storage,
        ("local_storage", "session_storage", "indexeddb_databases", "indexeddb_entries", "urls",
         "images", "image_discoveries"),
    ),
    "chromium_extensions": ReingestFixture(extensions, ("browser_extensions", "extraction_warnings")),
    "chromium_embedded_artifacts": ReingestFixture(embedded_artifacts, ("urls",)),
    # Cache entries without a time of their own get the time of the ingestion
    # as first and last seen. The run folder and the folder of the carved
    # pictures are named by the run id, so the stored paths of the copies
    # (and the picture's path in the source metadata) change with a new
    # extraction as the run id does; they are left out of the comparison.
    "cache_simple": ReingestFixture(cache, ("urls", "image_discoveries"),
                                    ingestion_time_columns={
                                        "urls": ("first_seen_utc", "last_seen_utc"),
                                        "browser_cache_inventory": ("extracted_path",),
                                        "image_discoveries": ("source_metadata_json",),
                                    }),
}
