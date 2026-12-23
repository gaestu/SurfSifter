"""Firefox Browser Storage: what of data.sqlite, webappsstore.sqlite and an
IndexedDB file cannot be read is reported, and costs nothing else (#233)."""
from __future__ import annotations

import base64
import json
import sqlite3
from pathlib import Path

import pytest

from extractors._shared import unread_parts
from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox.storage import FirefoxBrowserStorageExtractor
from extractors.browser.firefox.storage._parsers import (
    parse_indexeddb_sqlite,
    parse_modern_localstorage,
    parse_webappsstore,
)
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    assert_tags_stay,
    damage_last_leaf,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
)
from tests.fixtures.firefox_storage_files import ORIGIN, data_sqlite, indexeddb, snappy, webappsstore

PROFILE = "home/a/.mozilla/firefox/p.default/"
FOLDER = PROFILE + "storage/default/https+++a.example/"
DATA, WEBAPPS, IDB = FOLDER + "ls/data.sqlite", PROFILE + "webappsstore.sqlite", FOLDER + "idb/1mydb.sqlite"
LOCAL_STORAGE, INDEXEDDB = "Firefox Local Storage", "Firefox IndexedDB"
FINDS = "URLs, e-mail addresses, tokens and identifiers in the values"
MALFORMED = "database disk image is malformed"
FULL_KEYS = ["b'0k1'", "b'0k1'", "b'0k1'", "b'0k2'", "b'0k3'"]


def _entry(copy: Path, source: str, storage_format: str, origin: str = ORIGIN) -> dict:
    return {"browser": "firefox", "profile": "p.default", "extracted_path": copy.name, "logical_path": source,
            "storage_type": "indexeddb" if storage_format == "indexeddb" else "local_storage",
            "storage_format": storage_format, "origin": origin}


def _run(not_read_run, *entries):  # noqa: F811
    run = not_read_run(FirefoxBrowserStorageExtractor())
    run.manifest(*(_entry(run.output_dir / name, *rest) for name, *rest in entries), files_key="storage_locations")
    return run


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = _run(not_read_run, ("data.sqlite", DATA, "modern_ls"))
    run.copy = run.output_dir / "data.sqlite"
    return run


@pytest.fixture
def old_run(not_read_run):  # noqa: F811
    run = _run(not_read_run, ("webappsstore.sqlite", WEBAPPS, "webappsstore", ""))
    run.copy = run.output_dir / "webappsstore.sqlite"
    return run


@pytest.fixture
def idb_run(not_read_run):  # noqa: F811
    run = _run(not_read_run, ("idb.sqlite", IDB, "indexeddb"))
    run.copy = indexeddb(run.output_dir / "idb.sqlite")
    return run


def _keys(run) -> list:
    return run.values("SELECT key FROM local_storage")


def _entries(run) -> list:
    return run.values("SELECT key FROM indexeddb_entries")


def _tables(run) -> dict:
    return {table: run.rows(f"SELECT count(*) FROM {table}")[0][0] for table in (
        "local_storage", "indexeddb_databases", "indexeddb_entries", "urls", "emails", "storage_tokens",
        "storage_identifiers")}


# ------------------------------------------------------------ in full

def test_files_that_are_read_in_full(not_read_run) -> None:  # noqa: F811
    run = _run(
        not_read_run, ("data.sqlite", DATA, "modern_ls"), ("webappsstore.sqlite", WEBAPPS, "webappsstore", ""),
        ("idb.sqlite", IDB, "indexeddb"),
    )
    data_sqlite(run.output_dir / "data.sqlite", [("k", b"see https://zero.test/")])
    webappsstore(run.output_dir / "webappsstore.sqlite", [("old", "v")])
    indexeddb(run.output_dir / "idb.sqlite")
    run.ingest().assert_success(DATA, WEBAPPS, IDB)
    assert run.rows("SELECT key, origin FROM local_storage ORDER BY key") == [("k", ORIGIN), ("old", ORIGIN)]
    assert _entries(run) == FULL_KEYS
    assert run.values("SELECT url FROM urls") == ["https://one.test/", "https://zero.test/"]
    assert run.rows(
        "SELECT logical_path, artifact_type, records_parsed, urls_parsed, file_md5"
        " FROM browser_cache_inventory ORDER BY id"
    ) == [
        (DATA, "local_storage", 1, 1, "0" * 32),
        (WEBAPPS, "local_storage", 1, 0, "0" * 32),
        (IDB, "indexeddb", 5, 1, "0" * 32),
    ]


@pytest.mark.parametrize("name, make, source", [("run", data_sqlite, DATA), ("old_run", webappsstore, WEBAPPS)])
def test_an_empty_table_is_no_fault(request, name, make, source) -> None:
    used = request.getfixturevalue(name)
    make(used.copy)
    used.ingest().assert_success(source)
    assert _keys(used) == []


def test_a_database_without_a_store_is_no_fault(idb_run) -> None:
    execute(idb_run.copy, "".join(f"DELETE FROM {table};" for table in (
        "object_store", "object_store_index", "object_data", "index_data", "unique_index_data")))
    idb_run.ingest().assert_success(IDB)
    assert idb_run.rows("SELECT database_name, database_version, object_stores, total_entries"
                        " FROM indexeddb_databases") == [("mydb", 3, None, 0)]


# ------------------------------------------------------------ Local Storage

def test_a_value_that_cannot_be_read_is_empty_and_named(run) -> None:
    good = snappy(b"a text of the page")
    data_sqlite(run.copy, [
        ("cut", good[:-3], 18, 1, 1), ("good", good, 18, 1, 1), ("packed", b"xyz", 3, 1, 7),
        ("turned", b"xyz", 3, 9, 0), ("type", b"xyz", 3, 1, "x"),
    ])
    run.ingest().assert_partial(
        LOCAL_STORAGE, DATA, run.copy,
        "Local Storage: 4 value(s) of kept row(s) not read, the first: ValueError: the compressed value is damaged:"
        " it ends too early",
    )
    assert run.rows("SELECT key, value, value_type, value_size, notes FROM local_storage ORDER BY key") == [
        ("cut", None, None, 36, f"compression=1; value not read ({len(good) - 3} bytes stored, Snappy)"),
        ("good", "a text of the page", "string", 36, "compression=1"),
        ("packed", None, None, 6, "compression=7; value not read (3 bytes stored)"),
        ("turned", None, None, 6, "value not read (3 bytes stored)"),
        ("type", None, None, 6, "value not read (3 bytes stored)"),
    ]
    assert run.values("SELECT item_name || ' ' || item_value FROM extraction_warnings") == [
        "COMPRESSION_TYPE 7", "CONVERSION_TYPE 9"]


def test_a_damaged_text_keeps_what_can_be_read(run) -> None:
    data_sqlite(run.copy, [("a", b"caf\xe9 au lait", 12, 1, 0), ("b", b"good")])
    run.ingest().assert_partial(
        LOCAL_STORAGE, DATA, run.copy,
        "Local Storage: 1 value(s) of kept row(s) not read, the first: ValueError: the text of a value is not valid"
        " UTF-8",
    )
    assert run.rows("SELECT key, value FROM local_storage ORDER BY key") == [("a", "caf\ufffd au lait"), ("b", "good")]


def test_a_key_that_is_no_text_costs_its_row_only(run) -> None:
    data_sqlite(run.copy, [("a", b"1"), ("b", b"2"), ("c", b"3")])
    set_text_bytes(run.copy, "data", "key", b"\xff\xfe", 2)
    run.ingest().assert_partial(
        LOCAL_STORAGE, DATA, run.copy,
        "Local Storage: 1 row(s) not read, the first: ValueError: the text of key is not valid UTF-8",
    )
    assert _keys(run) == ["a", "c"]


@pytest.mark.parametrize("damage", [
    lambda path: execute(path, "DROP TABLE data"),
    lambda path: damage_table(path, "data"),
    lambda path: path.write_bytes(b"no database" * 200),
], ids=["no table", "damaged", "no database"])
def test_a_damaged_file_among_good_ones(not_read_run, damage) -> None:  # noqa: F811
    run = _run(
        not_read_run, ("bad.sqlite", DATA, "modern_ls"), ("webappsstore.sqlite", WEBAPPS, "webappsstore", ""),
        ("idb.sqlite", IDB, "indexeddb"),
    )
    bad = data_sqlite(run.output_dir / "bad.sqlite", [("k", b"v")])
    damage(bad)
    webappsstore(run.output_dir / "webappsstore.sqlite", [("old", "v")])
    indexeddb(run.output_dir / "idb.sqlite")
    run.ingest().assert_file_failed(DATA, bad, "")
    assert run.inventory[WEBAPPS] == run.inventory[IDB] == ("ok", None)
    assert _keys(run) == ["old"] and _entries(run) == FULL_KEYS


def test_reading_that_stops_keeps_the_rows_before(run) -> None:
    data_sqlite(run.copy, [(f"k{n:04}", b"value %04d " % n + b"x" * 500) for n in range(200)])
    damage_last_leaf(run.copy, b"value 0199 ")
    run.ingest()
    [reason] = run.run_log_warnings
    assert f"Local Storage not read in full: reading data stopped after {len(_keys(run))} row(s): {MALFORMED}" in reason
    assert 0 < len(_keys(run)) < 200
    assert run.inventory[DATA][0] == "partial" and run.statuses == ("partial", "partial")


def test_webappsstore_values_that_cannot_be_used(old_run) -> None:
    webappsstore(old_run.copy, [("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")])
    set_text_bytes(old_run.copy, "webappsstore2", "value", b"caf\xe9", 1)
    set_text_bytes(old_run.copy, "webappsstore2", "originAttributes", b"\xff", 2)
    set_text_bytes(old_run.copy, "webappsstore2", "scope", b"\xff", 3)
    old_run.ingest().assert_partial(
        LOCAL_STORAGE, WEBAPPS, old_run.copy,
        "Local Storage: 2 value(s) of kept row(s) not read, the first: ValueError: the text of a value is not valid"
        " UTF-8",
        "Local Storage: 1 row(s) not read, the first: ValueError: the text of scope is not valid UTF-8",
    )
    # A container that is not known is not "no container"
    # and the size of a damaged value is that of its bytes
    assert old_run.rows("SELECT key, value, user_context_id, value_size FROM local_storage ORDER BY key") == [
        ("a", "caf\ufffd", 0, 4), ("b", "2", None, 1), ("d", "4", 0, 1)]


def test_a_webappsstore_without_its_table(old_run) -> None:
    execute(old_run.copy, "CREATE TABLE other (x)")
    old_run.ingest().assert_file_failed(WEBAPPS, old_run.copy, "the file has no table webappsstore2")


def test_the_origin_of_a_file_whose_folder_gives_none(not_read_run) -> None:  # noqa: F811
    run = _run(not_read_run, ("data.sqlite", PROFILE + "data.sqlite", "modern_ls", None))
    copy = data_sqlite(run.output_dir / "data.sqlite", [("k", b"v")])
    run.ingest().assert_success(PROFILE + "data.sqlite")
    assert run.values("SELECT origin FROM local_storage") == [ORIGIN]
    execute(copy, "DROP TABLE database")
    run.ingest().assert_partial(
        LOCAL_STORAGE, PROFILE + "data.sqlite", copy, "origin not read: the file has no table database")
    assert _keys(run) == ["k"]


# ------------------------------------------------------------ IndexedDB: parts that are independent

PARTS = {
    "database": ("details of the database", FULL_KEYS),
    "object_store": ("names of the object stores", FULL_KEYS),
    "object_data": ("object data", ["b'0k1'"] * 2),
    "object_store_index": ("names of the indexes", FULL_KEYS),
    "index_data": ("index_data", FULL_KEYS[1:]),
    "unique_index_data": ("unique_index_data", FULL_KEYS[1:]),
}


@pytest.mark.parametrize("table", PARTS)
@pytest.mark.parametrize("damage", ["dropped", "damaged"])
def test_a_part_of_indexeddb_costs_no_other_part(idb_run, table: str, damage: str) -> None:
    part, keys = PARTS[table]
    if damage == "dropped":
        execute(idb_run.copy, f"DROP TABLE {table}")
        reason = f"{part} not read: the file has no table {table}"
    else:
        damage_table(idb_run.copy, table)
        reason = f"{part} not read: the query on {table} failed: {MALFORMED}"
    idb_run.ingest().assert_partial(INDEXEDDB, IDB, idb_run.copy, reason)
    assert _entries(idb_run) == keys
    [(name, origin, version, stores)] = idb_run.rows(
        "SELECT database_name, origin, database_version, object_stores FROM indexeddb_databases")
    assert origin == ORIGIN
    # Without its own name the database has that of the file in the evidence
    assert (name, version) == (("1mydb", None) if table == "database" else ("mydb", 3))
    assert stores == (None if table == "object_store" else '["users"]')
    assert idb_run.values("SELECT url FROM urls") == ([] if table == "object_data" else ["https://one.test/"])


def test_the_tables_of_the_past_beside_an_empty_one(idb_run) -> None:
    execute(idb_run.copy, "DELETE FROM object_data; CREATE TABLE object_data_1 (key BLOB, data BLOB);"
                          "INSERT INTO object_data_1 VALUES ('a', 'x')")
    idb_run.ingest().assert_success(IDB)
    assert _entries(idb_run) == ["a", *FULL_KEYS[:2]]


def test_the_tables_of_the_past_beside_a_damaged_one(idb_run) -> None:
    execute(idb_run.copy, "CREATE TABLE object_data_1 (key BLOB, data BLOB);"
                          "INSERT INTO object_data_1 VALUES ('a', 'x')")
    damage_table(idb_run.copy, "object_data")
    idb_run.ingest().assert_partial(
        INDEXEDDB, IDB, idb_run.copy, f"object data not read: the query on object_data failed: {MALFORMED}")
    assert _entries(idb_run) == ["a", *FULL_KEYS[:2]]


def test_the_tables_of_the_past_are_not_searched_after_a_failure(idb_run) -> None:
    """Without object_data the tables object_data_* are read; each one is
    reported once, and one that cannot be read costs no other."""
    execute(idb_run.copy, """
        DROP TABLE object_data;
        CREATE TABLE object_data_1 (key BLOB, data BLOB); CREATE TABLE object_data_2 (key BLOB, data BLOB);
        INSERT INTO object_data_1 VALUES ('a', 'x'); INSERT INTO object_data_2 VALUES ('b', 'y');
    """)
    damage_table(idb_run.copy, "object_data_1")
    idb_run.ingest().assert_partial(
        INDEXEDDB, IDB, idb_run.copy, f"object_data_1 not read: the query on object_data_1 failed: {MALFORMED}")
    assert _entries(idb_run) == ["b", *FULL_KEYS[:2]]


def test_an_indexeddb_file_of_which_nothing_is_read(idb_run) -> None:
    for table in PARTS:
        damage_table(idb_run.copy, table)
    idb_run.ingest()
    [error] = idb_run.log.errors
    assert error.startswith(f"Failed to ingest {IDB} (copy idb.sqlite): details of the database not read: ")
    assert all(f"{part} not read" in error for part, _keys in PARTS.values())
    assert idb_run.inventory[IDB][0] == "error"
    assert set(_tables(idb_run).values()) == {0}


def test_an_indexeddb_file_without_its_tables(idb_run) -> None:
    idb_run.copy.unlink()
    execute(idb_run.copy, "CREATE TABLE other (x)")
    idb_run.ingest().assert_file_failed(IDB, idb_run.copy, "the file has none of the tables of IndexedDB")


# ------------------------------------------------------------ the search of the values

def test_a_find_that_cannot_be_written_costs_no_row(run, monkeypatch) -> None:
    import core.database

    def fail(*_args, **_kwargs):
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(core.database, "insert_urls", fail)
    data_sqlite(run.copy, [("a", b"see https://one.test/ and anna@mail.test"), ("b", b"see https://two.test/")])
    run.ingest().assert_partial(
        LOCAL_STORAGE, DATA, run.copy, "2 row(s) for the table urls not read: OperationalError: disk full")
    assert _tables(run) == {
        "local_storage": 2, "indexeddb_databases": 0, "indexeddb_entries": 0, "urls": 0, "emails": 1,
        "storage_tokens": 0, "storage_identifiers": 0}


def test_a_value_that_cannot_be_searched_costs_no_other(run, monkeypatch) -> None:
    from extractors.browser.firefox.storage.analyzer import StorageValueAnalyzer
    real = StorageValueAnalyzer.finds

    def finds(self, key, value):
        yield from real(self, key, value)
        if key == "a":
            raise RuntimeError("no search")

    monkeypatch.setattr(StorageValueAnalyzer, "finds", finds)
    data_sqlite(run.copy, [("a", b"https://one.test/"), ("b", b"https://two.test/")])
    run.ingest().assert_partial(
        LOCAL_STORAGE, DATA, run.copy, f"{FINDS}: 1 value(s) not read, the first: RuntimeError: no search")
    assert _keys(run) == ["a", "b"]
    assert run.values("SELECT url FROM urls") == ["https://one.test/", "https://two.test/"]


def test_json_that_cannot_be_taken_apart_is_counted(run) -> None:
    deep = b"[" * 200_000 + b'"https://one.test/"' + b"]" * 200_000
    data_sqlite(run.copy, [("deep", deep), ("number", b'{"n": ' + b"9" * 5_000 + b', "u": "https://two.test/"}')])
    run.ingest()
    [warning] = run.run_log_warnings
    assert f"{FINDS}: 2 value(s) not read, the first: RecursionError" in warning
    assert _keys(run) == ["deep", "number"]
    assert run.values("SELECT url FROM urls") == ["https://one.test/", "https://two.test/"]


def test_the_whole_value_is_searched_and_a_part_is_stored(run) -> None:
    text = "x" * 5_000 + " https://far.test/"
    data_sqlite(run.copy, [("a", text.encode()), ("b", snappy(text.encode()), len(text), 1, 1)])
    run.ingest().assert_success(DATA)
    assert run.rows("SELECT length(value), value_size FROM local_storage") == [(4096, 2 * len(text))] * 2
    assert run.values("SELECT url FROM urls") == ["https://far.test/"] * 2


def test_a_long_token_is_cut_and_says_so(run) -> None:
    data_sqlite(run.copy, [("session", b"A1b2" * 2_000)])
    run.ingest().assert_success(DATA)
    [(length, notes)] = run.rows("SELECT length(token_value), notes FROM storage_tokens")
    assert length == 4096 and "cut to 4096 of 8000 characters" in notes


def _jwt(claims) -> str:
    header, payload = (
        base64.urlsafe_b64encode(json.dumps(part).encode()).decode().rstrip("=") for part in ({"alg": "none"}, claims))
    return f"{header}.{payload}.c2ln"


def test_a_token_with_odd_claims_costs_no_other(run) -> None:
    """A list of audiences that are no texts, an issuer that is an object,
    half a surrogate pair."""
    data_sqlite(run.copy, [
        ("jwt audience", _jwt({"aud": ["one", 2, None], "sub": "good"}).encode()),
        ("jwt issuer", _jwt({"iss": {"a": 1}, "sub": [1], "email": {"b": 2}}).encode()),
        ("json", b'{"access_token": "\\ud800' + b"x" * 40 + b'", "u": "https://one.test/"}'),
        ("jwt plain", _jwt({"iss": "https://good.test", "sub": "good"}).encode()),
    ])
    run.ingest().assert_success(DATA)
    tokens = {key: rest for key, *rest in run.rows(
        "SELECT storage_key, issuer, subject, audience, associated_email FROM storage_tokens")}
    assert tokens["jwt audience"] == [None, "good", "one, 2, None", None]
    assert tokens["jwt issuer"] == ['{"a": 1}', "[1]", None, '{"b": 2}']
    assert tokens["jwt plain"] == ["https://good.test", "good", None, None]
    assert run.rows("SELECT substr(token_value, 1, 7) FROM storage_tokens WHERE storage_key = 'json'") == [
        ("\\ud800x",)]


def test_many_finds_are_written_in_parts(run, monkeypatch) -> None:
    from extractors.browser.firefox.storage import _value_search
    monkeypatch.setattr(_value_search, "FINDS_PER_BATCH", 10)
    data_sqlite(run.copy, [("a", " ".join(f"https://s{n}.test/" for n in range(35)).encode())])
    run.ingest().assert_success(DATA)
    assert _tables(run)["urls"] == run.result.counts["urls"] == 35


# ------------------------------------------------------------ the unit of a file

def test_a_file_that_cannot_be_written_leaves_nothing(run, monkeypatch) -> None:
    import core.database

    real = core.database.insert_local_storages

    def write_then_fail(*args, **kwargs):
        real(*args, **kwargs)
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(core.database, "insert_local_storages", write_then_fail)
    data_sqlite(run.copy, [("a", b"https://one.test/")])
    run.ingest().assert_file_failed(DATA, run.copy, "disk full")
    assert set(_tables(run).values()) == {0}


# ------------------------------------------------------------ texts of the evidence

ODD = f"odd\ud800\x00\x1b[2J\n{FORGED}"


def test_texts_that_sqlite_cannot_store(run) -> None:
    raw = ODD.encode("utf-16-le", "surrogatepass")
    data_sqlite(run.copy, [("k", raw, len(ODD), 0, 0), ("nul\x00key", b"a\x00b")])
    run.ingest().assert_success(DATA)
    stored = dict(run.rows("SELECT key, value FROM local_storage"))
    assert stored["k"].startswith("odd\\ud800") and stored["nul\x00key"] == "a\x00b"
    assert run.rows("SELECT value_size FROM local_storage WHERE key = 'k'") == [(2 * len(ODD),)]


def test_one_line_in_every_log(not_read_run) -> None:  # noqa: F811
    source = f"{FOLDER}ls/marker\x1b[2J\n{FORGED}/data.sqlite"
    run = _run(not_read_run, ("data.sqlite", source, "modern_ls"))
    data_sqlite(run.output_dir / "data.sqlite", [("a", b"\xff"), ("b", b"good")])
    assert_one_line_in_every_log(run, "marker")


def test_one_line_in_every_log_for_an_error(not_read_run) -> None:  # noqa: F811
    source = f"{FOLDER}idb/marker\x1b[2J\n{FORGED}/1.sqlite"
    run = _run(not_read_run, ("idb.sqlite", source, "indexeddb"))
    execute(run.output_dir / "idb.sqlite", "CREATE TABLE other (x)")
    assert_one_line_in_every_log(run, "marker")


# ------------------------------------------------------------ strict without UnreadParts

def test_without_unread_the_parsers_are_strict(tmp_path) -> None:
    loc = {"logical_path": DATA, "origin": ORIGIN}
    data = data_sqlite(tmp_path / "data.sqlite", [("a", b"\xff")])
    with pytest.raises(PartNotRead, match="not valid UTF-8"):
        list(parse_modern_localstorage(data, loc, "run", 100))
    old = webappsstore(tmp_path / "webappsstore.sqlite", [("a", "1")])
    set_text_bytes(old, "webappsstore2", "key", b"\xff", 1)
    with pytest.raises(PartNotRead, match="not valid UTF-8"):
        list(parse_webappsstore(old, loc, "run", 100))
    idb = indexeddb(tmp_path / "idb.sqlite")
    execute(idb, "DROP TABLE object_store")
    with pytest.raises(PartNotRead, match="no table object_store"):
        parse_indexeddb_sqlite(idb, loc, "run", 100)


# ------------------------------------------------------------ small files made to be large

def test_an_origin_that_is_repeated_in_every_row(not_read_run, monkeypatch) -> None:  # noqa: F811
    monkeypatch.setattr(unread_parts, "_MIN_TEXT_LIMIT", 100_000)
    monkeypatch.setattr(unread_parts, "_TEXT_LIMIT_OF_SIZE", 0)
    run = _run(not_read_run, ("data.sqlite", PROFILE + "data.sqlite", "modern_ls", None))
    data_sqlite(run.output_dir / "data.sqlite", [(f"k{n}", b"v") for n in range(500)], origin="o" * 10_000)
    run.ingest()
    assert len(_keys(run)) == 10
    assert "490 row(s) not read, the first: ValueError: the long texts of the file" in run.run_log_warnings[0]


def test_a_key_that_is_repeated_in_every_find(run, monkeypatch) -> None:
    monkeypatch.setattr(unread_parts, "_MIN_TEXT_LIMIT", 200_000)
    monkeypatch.setattr(unread_parts, "_TEXT_LIMIT_OF_SIZE", 0)
    fields = ",".join(f'{{"user_id": "{n}"}}' for n in range(1_000))
    data_sqlite(run.copy, [("k" * 20_000, f"[{fields}]".encode())])
    run.ingest()
    assert _tables(run)["local_storage"] == 1 and 0 < _tables(run)["storage_identifiers"] <= 13
    assert f"{FINDS}: 1 value(s) not read" in run.run_log_warnings[0]


@pytest.mark.parametrize("name", ["data.sqlite", "idb.sqlite"])
def test_a_short_name_that_is_repeated_in_every_row(not_read_run, monkeypatch, name) -> None:  # noqa: F811
    """Of an origin and of an object store: rows of a few bytes."""
    monkeypatch.setattr(unread_parts, "_MIN_TEXT_LIMIT", 100_000)
    monkeypatch.setattr(unread_parts, "_TEXT_LIMIT_OF_SIZE", 0)
    if name == "data.sqlite":
        run = _run(not_read_run, (name, PROFILE + name, "modern_ls", None))
        data_sqlite(run.output_dir / name, [(f"k{n}", b"") for n in range(500)], origin="o" * 1_000)
        rows = _keys(run.ingest())
    else:
        run = _run(not_read_run, (name, IDB, "indexeddb"))
        execute(indexeddb(run.output_dir / name),
                "DELETE FROM object_data; DELETE FROM index_data; DELETE FROM unique_index_data;"
                "UPDATE object_store SET name = printf('%.*c', 1000, 'x');"
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500)"
                "INSERT INTO object_data SELECT 1, X'', NULL, NULL, X'' FROM n")
        rows = _entries(run.ingest())
    assert len(rows) == 100
    assert "400 row(s) not read, the first: ValueError: the long texts of the file" in run.run_log_warnings[0]


def test_very_many_short_finds(run, monkeypatch) -> None:
    """The row of a find takes more than its address."""
    monkeypatch.setattr(unread_parts, "_MIN_TEXT_LIMIT", 500_000)
    monkeypatch.setattr(unread_parts, "_TEXT_LIMIT_OF_SIZE", 0)
    data_sqlite(run.copy, [("a", b"a@b.cc " * 10_000)])
    run.ingest()
    assert _tables(run)["local_storage"] == 1 and 500 < _tables(run)["emails"] < 1_400
    assert f"{FINDS}: 1 value(s) not read" in run.run_log_warnings[0]


def test_a_value_full_of_finds_costs_the_other_values_nothing(run, monkeypatch) -> None:
    """The finds of the others are stored until their reserve is used up too."""
    monkeypatch.setattr(unread_parts, "_MIN_TEXT_LIMIT", 200_000)
    monkeypatch.setattr(unread_parts, "_TEXT_LIMIT_OF_SIZE", 0)
    data_sqlite(run.copy, [
        ("a", b"a@b.cc " * 10_000), *((f"k{n:03}", f"see https://site{n}.test/".encode()) for n in range(500))])
    run.ingest()
    urls = run.values("SELECT url FROM urls")
    assert "https://site0.test/" in urls and 200 < len(urls) < 400
    assert f"{FINDS}: {501 - len(urls)} value(s) not read" in run.run_log_warnings[0]


def test_claims_that_are_long_lists(run) -> None:
    from extractors.browser.firefox.storage.analyzer import MAX_CLAIMS_LENGTH
    data_sqlite(run.copy, [("jwt", _jwt({"sub": [1] * MAX_CLAIMS_LENGTH}).encode())])
    run.ingest().assert_partial(
        LOCAL_STORAGE, DATA, run.copy,
        f"{FINDS}: 1 value(s) not read, the first: ValueError: the claims of a token are too long")
    assert run.rows("SELECT subject, notes FROM storage_tokens") == [
        (None, f"claims not read: they are too long; cut to 4096 of {len(_jwt({'sub': [1] * MAX_CLAIMS_LENGTH}))} characters")]


def test_many_unknown_types_give_few_warnings(run) -> None:
    data_sqlite(run.copy, [(f"k{n}", b"v", 1, 1, n) for n in range(1_000)])
    run.ingest()
    assert 0 < run.rows("SELECT count(*) FROM extraction_warnings")[0][0] <= 50


# ------------------------------------------------------------ existing cases

def test_tags_stay_on_what_was_searched_in_part(run) -> None:
    """Up to v0.5.1-beta: a token by the hash of its first 4096 characters, a
    time that was any of several."""
    data_sqlite(run.copy, [
        ("access_token", b"A" * 5_000),
        ("user", b'{"user_id": "abc", "time": 1700000000, "expiration": 1800000000, "url": "https://x.test/"}'),
    ])
    run.ingest()
    assert_tags_stay(run, "auth_token", "storage_tokens", "token_hash = 'old', notes = NULL")


def test_tags_stay_on_a_token_whose_type_is_known_now(run) -> None:
    """Its second dot is behind character 4096: it was stored by the name of its key."""
    data_sqlite(run.copy, [("auth_cut", _jwt({"sub": "u2", "x": "y" * 4_500}).encode())])
    run.ingest()
    assert run.rows("SELECT token_type, risk_level, subject FROM storage_tokens") == [("jwt", "high", "u2")]
    assert_tags_stay(run, "auth_token", "storage_tokens",
                     "token_type = 'unknown', risk_level = 'medium', subject = NULL, token_hash = 'old', notes = NULL")


@pytest.mark.parametrize("kind, table", [("url", "urls"), ("storage_identifier", "storage_identifiers")])
def test_tags_stay_when_the_time_is_another_one(run, kind, table) -> None:
    data_sqlite(run.copy, [
        ("user", b'{"user_id": "abc", "time": 1700000000, "expiration": 1800000000, "url": "https://x.test/"}')])
    run.ingest()
    assert_tags_stay(run, kind, table, "first_seen_utc = '2027-01-15T08:00:00+00:00', last_seen_utc = first_seen_utc")


def test_tags_stay_on_the_entries_of_a_database_without_a_name(idb_run) -> None:
    execute(idb_run.copy, "UPDATE database SET name = ''")
    idb_run.ingest()
    assert idb_run.values("SELECT database_name FROM indexeddb_databases") == ["1mydb"]
    idb_run.evidence_db.execute("UPDATE indexeddb_databases SET database_name = 'idb'")
    assert_tags_stay(idb_run, "indexeddb_entry", "indexeddb_entries", "value = value")

def test_tags_stay_when_a_value_is_read_now(run) -> None:
    data_sqlite(run.copy, [("a", snappy(b"a text of the page"), 18, 1, 1), ("b", b"plain")])
    run.ingest()
    assert_tags_stay(
        run, "local_storage", "local_storage",
        "value = '[compressed: 20 bytes]', value_type = 'compressed', value_size = 20, notes = 'old'",
    )
