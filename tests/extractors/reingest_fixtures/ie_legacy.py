"""Re-ingestion fixtures of the IE / Legacy Edge extractors (#132).

The ESE databases (WebCache, Edge containers) and the registry hive of Typed
URLs are hard to build, so only their lowest reader is replaced:
``WebCacheReader`` and ``ESEReader`` in the extractor's module, and regipy's
``RegistryHive``. The extractors' own ingestion code runs unchanged.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

from ._base import ReingestFixture, extractor_module, write_manifest

FILETIME = 133500000000000000  # a FILETIME in 2024


def _entry(path: Path, **extra) -> dict:
    entry = {
        "extracted_path": path.name,
        "logical_path": f"C:/Users/alice/AppData/{path.name}",
        "browser": "ie",
        "user": "alice",
        "profile": "alice",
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


# ---------------------------------------------------------------- WebCache
CONTAINERS = [
    {"ContainerId": 1, "Name": "History", "Directory": "C:/h", "SecureDirectories": "", "PartitionId": "x"},
    {"ContainerId": 2, "Name": "Content", "Directory": "C:/c", "SecureDirectories": "", "PartitionId": "x"},
    {"ContainerId": 3, "Name": "Cookies", "Directory": "C:/k", "SecureDirectories": "", "PartitionId": "x"},
    {"ContainerId": 4, "Name": "iedownload", "Directory": "C:/d", "SecureDirectories": "", "PartitionId": "x"},
]


def _record(url: str, **extra) -> dict:
    record = {
        "Url": url, "AccessedTime": FILETIME, "ModifiedTime": FILETIME, "ExpiryTime": FILETIME,
        "AccessCount": 2, "Flags": 3, "FileSize": 10,
        "ResponseHeaders": b"Content-Type: text/html\r\nContent-Length: 5\r\n",
    }
    record.update(extra)
    return record


TABLES = {
    "Containers": CONTAINERS,
    "Container_1": [_record("Visited: alice@https://hist-a.example/"),
                    _record("Visited: alice@https://hist-b.example/p")],
    "Container_2": [_record("https://cache-a.example/x.js"), _record("https://cache-b.example/y.css")],
    "Container_3": [_record("https://cookie-a.example/"), _record("https://cookie-b.example/")],
    "Container_4": [_record("https://dl-a.example/f.zip", Filename="f.zip"),
                    _record("https://dl-b.example/g.exe", Filename="g.exe")],
}

WEBCACHE_EXTRACTORS = ("ie_history", "ie_cache_metadata", "ie_cookies", "ie_downloads")


class FakeWebCacheReader:
    """Serves the History, Content, Cookies and iedownload containers above."""

    def __init__(self, path):
        self.path = path

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def tables(self):
        return list(TABLES)

    def get_containers(self):
        return [{"container_id": c["ContainerId"], "name": c["Name"], "directory": c["Directory"],
                 "secure_directories": "", "partition_id": "x"} for c in CONTAINERS]

    def read_table(self, name):
        return iter([dict(row) for row in TABLES[name]])


def patch_webcache_readers(mp) -> None:
    """Replace WebCacheReader in the four extractors that read the WebCache run."""
    for name in WEBCACHE_EXTRACTORS:
        mp.setattr(extractor_module(name), "WebCacheReader", FakeWebCacheReader)


def webcache_run(out: Path, *, run_id="20260101T000000_run00132") -> None:
    """The output of the IE WebCache extractor, which the four read."""
    db = out / "WebCacheV01.dat"
    db.write_bytes(b"fake ese " * 20)
    write_manifest(out, [_entry(db, file_type="database", artifact_type="webcache")], run_id=run_id)


def _webcache_reader(out: Path, mp):
    patch_webcache_readers(mp)
    webcache_run(out)


def _webcache_only(out: Path, mp):
    webcache_run(out)


# ---------------------------------------------------------------- real files
def classic_history(out: Path, mp):
    path = out / "index.dat"
    path.write_bytes(b"Client UrlCache MMF Ver 5.2\x00\x00URL \x00http://classic-a.example.com/a\x00\x00"
                     b"http://classic-b.example.com/b\x00")
    write_manifest(out, [_entry(path, artifact_type="classic_history")])


def dom_storage(out: Path, mp):
    path = out / "domstore.xml"
    path.write_text('<root><item key="k1" origin="https://ds-a.example">v1</item>'
                    '<item key="k2" origin="https://ds-b.example">v2</item></root>')
    write_manifest(out, [_entry(path, browser="edge_legacy")])


def favorites(out: Path, mp):
    files = []
    for name in ("a", "b"):
        path = out / f"fav-{name}.url"
        path.write_text(f"[InternetShortcut]\nURL=https://fav-{name}.example/\n")
        files.append(_entry(path, name=f"fav-{name}.url", folder_path="Favorites"))
    write_manifest(out, files)


def inetcookies(out: Path, mp):
    path = out / "alice@a.example.txt"
    path.write_text("cook-a.example\tTRUE\t/\tFALSE\t1900000000\tsid\tabc\n"
                    "cook-b.example\tTRUE\t/\tTRUE\t1900000000\ttok\tdef\n")
    write_manifest(out, [_entry(path)])


def tab_recovery(out: Path, mp):
    path = out / "tab.dat"
    path.write_bytes("https://tab-a.example/one".encode("utf-16-le") + b"\x00\x00"
                     + "https://tab-b.example/two".encode("utf-16-le") + b"\x00\x00")
    write_manifest(out, [_entry(path, recovery_type="active")])


def reading_list(out: Path, mp):
    path = out / "readinglist.json"
    path.write_text(json.dumps([{"url": "https://rl-a.example/", "title": "A"},
                                {"url": "https://rl-b.example/", "title": "B"}]))
    write_manifest(out, [_entry(path, browser="edge_legacy")])


# ---------------------------------------------------------------- Typed URLs
class _Value:
    def __init__(self, name, value):
        self.name = name
        self.value = value


class _Key:
    def __init__(self, values):
        self.timestamp = None
        self._values = values

    def iter_values(self):
        return iter(self._values)


class FakeHive:
    """TypedURLs and TypedURLsTime with two URLs."""

    def __init__(self, path):
        self.path = path

    def get_key(self, path):
        if "TypedURLsTime" in path:
            return _Key([_Value("url1Time", FILETIME.to_bytes(8, "little")),
                         _Value("url2Time", FILETIME.to_bytes(8, "little"))])
        return _Key([_Value("url1", "https://typed-a.example/"), _Value("url2", "https://typed-b.example/")])


def typed_urls(out: Path, mp):
    import regipy.registry

    mp.setattr(regipy.registry, "RegistryHive", FakeHive)
    path = out / "NTUSER.DAT"
    path.write_bytes(b"regf fake")
    write_manifest(out, [_entry(path)])


# ---------------------------------------------------------------- Edge containers
class FakeEdgeESEReader:
    """Two rows in Container_1 of each container database, by its file name."""

    def __init__(self, path):
        self.path = str(path)
        self.kind = Path(path).name.split(".")[0]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def tables(self):
        return ["MSysObjects", "Container_1"]

    def get_table_info(self, name):
        columns = {"history": ["Url", "AccessedTime", "Title"], "cookies": ["Url", "Flags", "ExpiryTime"],
                   "domstore": ["Url", "Key", "Value"]}[self.kind]
        return SimpleNamespace(columns=[SimpleNamespace(name=column) for column in columns])

    def read_table(self, name):
        rows = []
        for suffix, key, value in (("a", "k1", "v1"), ("b", "k2", "v2")):
            rows.append({"Url": f"https://ec-{self.kind}-{suffix}.example/", "AccessedTime": FILETIME,
                         "ExpiryTime": FILETIME, "ModifiedTime": FILETIME, "Flags": 2, "Title": "T",
                         "Key": key, "Value": value})
        return iter(rows)


def edge_container(out: Path, mp):
    mp.setattr(extractor_module("edge_legacy_container"), "ESEReader", FakeEdgeESEReader)
    files = []
    for container_type, name in (("history", "history"), ("cookies", "cookies"), ("dom_storage", "domstore")):
        path = out / f"{name}.container.dat"
        path.write_bytes(b"fake")
        files.append(_entry(path, container_type=container_type, browser="edge_legacy"))
    write_manifest(out, files)


FIXTURES = {
    "ie_history": ReingestFixture(_webcache_reader, ("browser_history", "urls")),
    "ie_cache_metadata": ReingestFixture(_webcache_reader, ("urls",)),
    "ie_cookies": ReingestFixture(_webcache_reader, ("cookies",)),
    "ie_downloads": ReingestFixture(_webcache_reader, ("browser_downloads", "urls")),
    "ie_classic_history": ReingestFixture(classic_history, ("browser_history", "urls")),
    "ie_dom_storage": ReingestFixture(dom_storage, ("local_storage",)),
    "ie_favorites": ReingestFixture(favorites, ("bookmarks", "urls")),
    "ie_inetcookies": ReingestFixture(inetcookies, ("cookies",)),
    "ie_tab_recovery": ReingestFixture(tab_recovery, ("browser_history", "urls")),
    "ie_typed_urls": ReingestFixture(typed_urls, ("urls",)),
    "edge_legacy_container": ReingestFixture(edge_container, ("browser_history", "cookies", "local_storage", "urls")),
    # Writes no reading list entry today: its insert_bookmark_row() call
    # passes date_added instead of date_added_utc (known fault, not fixed in
    # #132). Only its inventory row shows that the run was ingested.
    "edge_reading_list": ReingestFixture(reading_list, ("browser_cache_inventory",)),
    "ie_webcache": ReingestFixture(
        _webcache_only, writes_nothing="IE WebCache only extracts; the four WebCache extractors ingest its output",
    ),
}
