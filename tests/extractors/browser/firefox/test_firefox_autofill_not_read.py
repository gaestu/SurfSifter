"""Firefox Autofill: what of the form history and of the saved logins cannot
be read is reported (#233)."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from core.database.helpers.tags import insert_tag, insert_tag_association
from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox.autofill import FirefoxAutofillExtractor, _parsers
from extractors.browser.firefox.autofill._parsers import parse_formhistory, parse_logins_json, parse_signons
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    assert_tags_stay,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

PROFILE = "home/a/.mozilla/firefox/p.default/"
HISTORY = PROFILE + "formhistory.sqlite"
LOGINS = PROFILE + "logins.json"
SIGNONS = PROFILE + "signons.sqlite"
MALFORMED = "database disk image is malformed"
WHAT = "Firefox Autofill"
US = 1_700_000_000_000_000
MS = 1_700_000_000_000
TIME = "2023-11-14T22:13:20+00:00"


def _history(path: Path) -> Path:
    """toolkit/components/satchel/FormHistory.sys.mjs, dbSchema."""
    execute(path, f"""
        CREATE TABLE moz_formhistory (id INTEGER PRIMARY KEY, fieldname TEXT NOT NULL, value TEXT NOT NULL,
            timesUsed INTEGER, firstUsed INTEGER, lastUsed INTEGER, guid TEXT);
        CREATE TABLE moz_deleted_formhistory (id INTEGER PRIMARY KEY, timeDeleted INTEGER, guid TEXT);
        CREATE TABLE moz_sources (id INTEGER PRIMARY KEY, source TEXT NOT NULL);
        CREATE TABLE moz_history_to_sources (history_id INTEGER, source_id INTEGER,
            PRIMARY KEY (history_id, source_id));
        INSERT INTO moz_formhistory VALUES (1, 'field1', 'value1', 2, {US}, {US}, 'guid1'),
            (2, 'field2', 'value2', 2, {US}, {US}, 'guid2'), (3, 'field3', 'value3', 2, {US}, {US}, 'guid3');
        INSERT INTO moz_deleted_formhistory VALUES (1, {US}, 'guid1'), (2, {US}, 'gone');
        INSERT INTO moz_sources VALUES (1, 'Example Search');
        INSERT INTO moz_history_to_sources VALUES (1, 1);
        PRAGMA user_version = 5;
    """)
    return path


def _login(n: int, **values) -> dict:
    """toolkit/components/passwordmgr/LoginStore.sys.mjs."""
    return {
        "id": n, "hostname": f"https://site{n}.example", "httpRealm": None,
        "formSubmitURL": f"https://site{n}.example", "usernameField": "user", "passwordField": "pass",
        "encryptedUsername": "VVNFUg==", "encryptedPassword": "UEFTUw==", "guid": f"{{guid{n}}}", "encType": 1,
        "timeCreated": MS, "timeLastUsed": MS, "timePasswordChanged": MS, "timesUsed": 3, "syncCounter": 1,
        "everSynced": False, "timeLastBreachAlertDismissed": None, "encryptedUnknownFields": None, **values,
    }


def _logins(path: Path, *logins) -> Path:
    path.write_text(json.dumps({"nextId": 9, "logins": list(logins), "version": 3}))
    return path


def _signons(path: Path) -> Path:
    """toolkit/components/passwordmgr/storage-mozStorage.js of Firefox 24."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE moz_logins (id INTEGER PRIMARY KEY, hostname TEXT NOT NULL, httpRealm TEXT, formSubmitURL TEXT,"
        " usernameField TEXT NOT NULL, passwordField TEXT NOT NULL, encryptedUsername TEXT NOT NULL,"
        " encryptedPassword TEXT NOT NULL, guid TEXT, encType INTEGER, timeCreated INTEGER, timeLastUsed INTEGER,"
        " timePasswordChanged INTEGER, timesUsed INTEGER)"
    )
    conn.executemany(
        "INSERT INTO moz_logins VALUES (?, ?, NULL, 'https://x', 'user', 'pass', 'VVNFUg==', 'UEFTUw==', ?, 1, ?, ?, ?, 3)",
        [(n, f"https://site{n}.example", f"guid{n}", MS, MS, MS) for n in (1, 2, 3)],
    )
    conn.commit()
    conn.close()
    return path


def _entry(copy: Path, source: str) -> dict:
    file_type = {HISTORY: "formhistory", LOGINS: "logins_json", SIGNONS: "signons"}.get(source, "logins_json")
    return {"browser": "firefox", "profile": "p.default", "extracted_path": copy.name, "logical_path": source,
            "file_type": file_type}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxAutofillExtractor())

    def use(source: str) -> Path:
        run.copy = run.output_dir / source.rsplit("/", 1)[1]
        run.manifest(_entry(run.copy, source))
        return run.copy

    run.use = use
    return run


def _fields(run) -> list:
    return run.values("SELECT name FROM autofill")


def _sites(run) -> list:
    return run.values("SELECT origin_url FROM credentials")


FIELDS = ["field1", "field2", "field3"]
SITES = [f"https://site{n}.example" for n in (1, 2, 3)]


# ------------------------------------------------------------ formhistory.sqlite

def test_a_form_history_that_is_read_in_full(run) -> None:
    _history(run.use(HISTORY))
    run.ingest().assert_success(HISTORY)
    assert run.rows("SELECT name, value, count, date_created_utc, date_last_used_utc, notes FROM autofill")[0] == (
        "field1", "value1", 2, TIME, TIME, "guid:guid1")
    assert run.rows(
        "SELECT guid, time_deleted_utc, original_fieldname, original_value, notes FROM deleted_form_history ORDER BY id"
    ) == [
        ("guid1", TIME, "field1", "value1", "correlated:moz_formhistory | sources:Example Search"),
        ("gone", TIME, None, None, None),
    ]
    assert run.rows("SELECT item_name FROM extraction_warnings") == []


def test_an_empty_form_history(run) -> None:
    execute(_history(run.use(HISTORY)), "DELETE FROM moz_formhistory; DELETE FROM moz_deleted_formhistory")
    run.ingest().assert_success(HISTORY)
    assert _fields(run) == []


@pytest.mark.parametrize("script", [
    "DROP TABLE moz_sources; DROP TABLE moz_history_to_sources",
    "DROP TABLE moz_deleted_formhistory; DROP TABLE moz_sources; DROP TABLE moz_history_to_sources",
    "ALTER TABLE moz_formhistory RENAME COLUMN fieldname TO name",
    "DROP INDEX IF EXISTS x; ALTER TABLE moz_formhistory DROP COLUMN guid",
], ids=["version_4", "version_3", "name", "no_guid"])
def test_what_older_versions_do_not_have_costs_nothing(run, script: str) -> None:
    execute(_history(run.use(HISTORY)), script)
    run.ingest().assert_success(HISTORY)
    assert _fields(run) == FIELDS


def test_an_entry_without_a_usable_field_name_is_left_out(run) -> None:
    set_text_bytes(_history(run.use(HISTORY)), "moz_formhistory", "fieldname", b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, HISTORY, run.copy,
        "form history: 1 row(s) not read, the first: ValueError: the text of fieldname is not valid UTF-8",
    )
    assert _fields(run) == ["field1", "field3"]


@pytest.mark.parametrize(("column", "value", "error"), [
    ("value", b"\x00", "value is bytes, not a text"), ("timesUsed", "abc", "timesused is str, not a number"),
    ("firstUsed", "abc", "firstused is str, not a number"), ("lastUsed", b"\x00", "lastused is bytes, not a number"),
])
def test_a_value_that_cannot_be_used_keeps_the_entry(run, column: str, value, error: str) -> None:
    set_value(_history(run.use(HISTORY)), "moz_formhistory", column, value, 2)
    run.ingest().assert_partial(
        WHAT, HISTORY, run.copy,
        f"form history: 1 value(s) of kept row(s) not read, the first: TypeError: {error}",
    )
    assert _fields(run) == FIELDS


@pytest.mark.parametrize(("table", "reason", "fields", "deleted"), [
    ("moz_formhistory", f"form history not read: the query on moz_formhistory failed: {MALFORMED}", [], 2),
    ("moz_deleted_formhistory",
     f"deleted form history not read: the query on moz_deleted_formhistory failed: {MALFORMED}", FIELDS, 0),
    ("moz_sources",
     f"sources of the deleted form history not read: the query on moz_sources failed: {MALFORMED}", FIELDS, 2),
    ("moz_history_to_sources", "sources of the deleted form history not read: the query on "
     f"moz_history_to_sources failed: {MALFORMED}", FIELDS, 2),
])
def test_the_parts_are_read_independently(run, table: str, reason: str, fields: list, deleted: int) -> None:
    damage_table(_history(run.use(HISTORY)), table)
    run.ingest().assert_partial(WHAT, HISTORY, run.copy, reason)
    assert _fields(run) == fields
    assert run.rows("SELECT COUNT(*) FROM deleted_form_history") == [(deleted,)]


@pytest.mark.parametrize(("damage", "note"), [
    (lambda path: execute(path, "DROP TABLE moz_formhistory; DROP TABLE moz_deleted_formhistory"),
     "form history not read: the file has no table moz_formhistory"),
    (lambda path: execute(path, "DROP TABLE moz_deleted_formhistory; ALTER TABLE moz_formhistory RENAME fieldname TO x"),
     "form history not read: the table moz_formhistory has no column fieldname and no column name"),
    (lambda path: path.write_bytes(b"no database " * 100), "file is not a database"),
    (lambda path: path.write_bytes(b""), "form history not read: the file has no table moz_formhistory"),
], ids=["no_table", "no_field_name", "not_a_database", "zero_bytes"])
def test_a_form_history_of_which_nothing_can_be_read_among_good_files(run, damage, note: str) -> None:
    damage(_history(run.use(HISTORY)))
    logins = _logins(run.output_dir / "logins.json", _login(1))
    key = run.output_dir / "key4.db"
    key.write_bytes(b"key store, only copied")
    run.manifest(
        _entry(run.copy, HISTORY), _entry(logins, LOGINS),
        {**_entry(key, PROFILE + "key4.db"), "file_type": "key4"},
    )

    run.ingest().assert_file_failed(HISTORY, run.copy, note)

    assert run.inventory[LOGINS] == run.inventory[PROFILE + "key4.db"] == ("ok", None)
    assert _sites(run) == SITES[:1]


# ------------------------------------------------------------ logins.json

def test_logins_that_are_read_in_full(run) -> None:
    _logins(run.use(LOGINS), _login(1), _login(2, timesUsed=0))
    run.ingest().assert_success(LOGINS)
    assert run.rows(
        "SELECT origin_url, password_value_encrypted, date_created_utc, times_used, notes FROM credentials ORDER BY id"
    )[0] == (
        SITES[0], b"UEFTUw==", TIME, 3,
        "guid:{guid1}; encType:1; encryptedUsername:VVNFUg==; syncCounter:1; everSynced:False",
    )
    assert run.rows("SELECT item_name FROM extraction_warnings") == []


def test_a_file_without_a_login(run) -> None:
    _logins(run.use(LOGINS))
    run.ingest().assert_success(LOGINS)


def test_a_deleted_login_says_so(run) -> None:
    """storage-json.sys.mjs, #replaceLoginWithTombstone."""
    _logins(run.use(LOGINS), {
        "id": 1, "guid": "{g}", "timePasswordChanged": MS, "syncCounter": 1, "everSynced": True, "deleted": True,
    })
    run.ingest().assert_success(LOGINS)
    assert run.rows("SELECT origin_url, date_password_modified_utc, notes FROM credentials") == [
        ("", TIME, "deleted:true; guid:{g}; syncCounter:1; everSynced:True")
    ]
    assert run.rows("SELECT item_name FROM extraction_warnings") == []


def test_a_tag_stays_on_its_deleted_login(run) -> None:
    """The notes hold all that tells two deleted logins apart, and an earlier
    version did not write ``deleted:true`` into them."""
    _logins(run.use(LOGINS), *({"id": n, "guid": f"{{g{n}}}", "deleted": True} for n in (1, 2, 3)))
    run.ingest()
    evidence_id = run.case_context.evidence_id
    run.evidence_db.execute("UPDATE credentials SET notes = replace(notes, 'deleted:true; ', '')")
    [second] = run.values("SELECT id FROM credentials WHERE notes = 'guid:{g2}'")
    tag = insert_tag(run.evidence_db, evidence_id, "seen")
    insert_tag_association(run.evidence_db, tag, evidence_id, "credential", second)
    run.evidence_db.commit()

    run.ingest()

    assert run.rows("SELECT c.notes FROM credentials c JOIN tag_associations t ON t.artifact_id = c.id") == [
        ("deleted:true; guid:{g2}",)
    ]


def test_an_entry_that_is_no_login_is_left_out(run) -> None:
    _logins(run.use(LOGINS), _login(1), "text", _login(3))
    run.ingest().assert_partial(
        WHAT, LOGINS, run.copy,
        "logins: 1 record(s) not read, the first: the entry is a text, not an object",
    )
    assert _sites(run) == [SITES[0], SITES[2]]


@pytest.mark.parametrize(("name", "value", "error"), [
    ("encryptedPassword", 5, "TypeError: encryptedPassword is a number, not a text"),
    ("encryptedUsername", ["x"], "TypeError: encryptedUsername is a list, not a text"),
    ("httpRealm", {}, "TypeError: httpRealm is an object, not a text"),
    ("timeCreated", "abc", "TypeError: timeCreated is a text, not a number"),
    ("timesUsed", 10**30, "ValueError: timesUsed: the number has more than 64 bits"),
    ("hostname", None, "ValueError: the login has no hostname"),
])
def test_a_value_that_cannot_be_used_keeps_the_login(run, name: str, value, error: str) -> None:
    _logins(run.use(LOGINS), _login(1), _login(2, **{name: value}))
    run.ingest().assert_partial(
        WHAT, LOGINS, run.copy, f"logins: 1 value(s) of kept record(s) not read, the first: {error}",
    )
    assert _sites(run) == ([SITES[0], SITES[1]] if name != "hostname" else ["", SITES[0]])


def test_texts_and_keys_sqlite_cannot_store(run) -> None:
    """They are kept as escapes; also bytes that are not UTF-8."""
    text = json.dumps({"logins": [
        _login(1, usernameField="u\ud800", encryptedPassword="P\ud800", **{"k\ud800": 1}), _login(2, httpRealm="BYTE"),
    ], "r\ud800": 1})
    run.use(LOGINS).write_bytes(text.encode().replace(b"BYTE", b"caf\xe9"))
    run.ingest().assert_success(LOGINS)
    assert run.rows("SELECT username_element, password_value_encrypted, signon_realm FROM credentials ORDER BY id") == [
        ("u\\ud800", b"P\\ud800", None), ("user", b"UEFTUw==", "caf\\udce9"),
    ]
    assert run.values("SELECT item_name FROM extraction_warnings") == ["logins[].k\\ud800", "r\\ud800"]


@pytest.mark.parametrize(("content", "note"), [
    (b'{"logins": [', ""), (b"", ""), (b"[" * 200_000, ""),
    (b"[1]", "the content of the file is a list, not an object"),
    (b'{"nextId": 1}', "the file has no logins"),
    (b'{"logins": {"a": 1}}', "logins is an object, not a list"),
    (b'{"logins": [1, "x"]}', "logins: 2 record(s) not read, the first: the entry is a number, not an object"),
], ids=["cut_off", "empty", "nested", "list", "no_logins", "object", "no_objects"])
def test_logins_of_which_nothing_can_be_read_among_good_files(run, content: bytes, note: str) -> None:
    run.use(LOGINS).write_bytes(content)
    history = _history(run.output_dir / "formhistory.sqlite")
    run.manifest(_entry(run.copy, LOGINS), _entry(history, HISTORY))

    run.ingest().assert_file_failed(LOGINS, run.copy, note)

    assert run.inventory[HISTORY] == ("ok", None)
    assert _fields(run) == FIELDS
    assert run.rows("SELECT warning_type, source_file FROM extraction_warnings") == [("json_parse_error", LOGINS)]


# ------------------------------------------------------------ signons.sqlite

def test_the_times_of_signons_are_milliseconds(run) -> None:
    """nsILoginMetaInfo.idl: "in Unix Epoch milliseconds"."""
    _signons(run.use(SIGNONS))
    run.ingest().assert_success(SIGNONS)
    assert _sites(run) == SITES
    assert run.rows(
        "SELECT DISTINCT date_created_utc, date_last_used_utc, date_password_modified_utc FROM credentials"
    ) == [(TIME, TIME, TIME)]


def test_tags_stay_on_logins_whose_times_were_wrong(run) -> None:
    _signons(run.use(SIGNONS))
    run.ingest()
    assert_tags_stay(run, "credential", "credentials", "date_created_utc = '1970-01-20T16:13:20+00:00'")
    assert run.rows("SELECT DISTINCT date_created_utc FROM credentials") == [(TIME,)]


def test_signons_from_before_the_later_columns(run) -> None:
    copy = _signons(run.use(SIGNONS))
    for column in ("guid", "encType", "timeCreated", "timeLastUsed", "timePasswordChanged", "timesUsed"):
        execute(copy, f"ALTER TABLE moz_logins DROP COLUMN {column}")
    run.ingest().assert_success(SIGNONS)
    assert _sites(run) == SITES


@pytest.mark.parametrize(("column", "value", "error"), [
    ("encryptedPassword", b"\x00", "encryptedpassword is bytes, not a text"),
    ("timeCreated", "abc", "timecreated is str, not a number"),
])
def test_a_value_of_signons_that_cannot_be_used(run, column: str, value, error: str) -> None:
    set_value(_signons(run.use(SIGNONS)), "moz_logins", column, value, 2)
    run.ingest().assert_partial(
        WHAT, SIGNONS, run.copy, f"logins: 1 value(s) of kept row(s) not read, the first: TypeError: {error}",
    )
    assert _sites(run) == SITES


@pytest.mark.parametrize(("damage", "note"), [
    (lambda path: damage_table(path, "moz_logins"),
     f"logins not read: the query on moz_logins failed: {MALFORMED}"),
    (lambda path: execute(path, "DROP TABLE moz_logins"), "logins not read: the file has no table moz_logins"),
    (lambda path: execute(path, "ALTER TABLE moz_logins DROP COLUMN hostname"),
     "logins not read: the query on moz_logins failed: no such column: hostname"),
], ids=["page_overwritten", "no_table", "no_column"])
def test_signons_of_which_nothing_can_be_read(run, damage, note: str) -> None:
    damage(_signons(run.use(SIGNONS)))
    run.ingest().assert_file_failed(SIGNONS, run.copy, note)


# ------------------------------------------------------------ both ways to call, and the logs

@pytest.mark.parametrize(("make", "parse", "damage"), [
    (_history, parse_formhistory, lambda path: damage_table(path, "moz_deleted_formhistory")),
    (_history, parse_formhistory, lambda path: damage_table(path, "moz_history_to_sources")),
    (_history, parse_formhistory, lambda path: set_value(path, "moz_formhistory", "value", b"\x00", 2)),
    (_signons, parse_signons, lambda path: damage_table(path, "moz_logins")),
    (_logins, parse_logins_json, lambda path: _logins(path, "text")),
    (_logins, parse_logins_json, lambda path: _logins(path, _login(1, guid=5))),
], ids=["deleted", "sources", "value", "signons", "login", "login_value"])
def test_without_unread_parts_the_parsers_are_strict(tmp_path: Path, make, parse, damage) -> None:
    path = make(tmp_path / "copy")
    damage(path)
    with pytest.raises(PartNotRead):
        parse(path, "firefox", {"logical_path": "x"}, "run", "test")


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _logins(run.output_dir / f"logins\n{FORGED}\x1b[2J", _login(1), _login(2, guid=5))
    run.manifest(_entry(run.copy, f"{LOGINS}\n{FORGED}\x1b[31m"))
    assert_one_line_in_every_log(run, "logins: 1 value(s) of kept record(s) not read")


# ------------------------------------------------------------ files made to be large, and the journal

def test_sources_that_share_their_ids_do_not_multiply(run) -> None:
    """3,000 sources and 3,000 links with one id were nine million rows."""
    execute(_history(run.use(HISTORY)), """
        DROP TABLE moz_sources; DROP TABLE moz_history_to_sources;
        CREATE TABLE moz_sources (id INTEGER, source TEXT);
        CREATE TABLE moz_history_to_sources (history_id INTEGER, source_id INTEGER);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000)
            INSERT INTO moz_sources SELECT 1, 'Example' FROM n;
        INSERT INTO moz_history_to_sources SELECT 1, 1 FROM moz_sources;
    """)
    rows = 0
    read_rows = _parsers.read_rows

    def counted(*args, **kwargs):
        nonlocal rows
        for row in read_rows(*args, **kwargs):
            rows += 1
            yield row

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(_parsers, "read_rows", counted)
        run.ingest().assert_success(HISTORY)
    assert rows < 10_000
    assert run.values("SELECT notes FROM deleted_form_history WHERE notes IS NOT NULL") == [
        "correlated:moz_formhistory | sources:" + "; ".join(["Example"] * 5)
    ]


@pytest.mark.parametrize(("make", "source"), [(_history, HISTORY), (_signons, SIGNONS)])
def test_the_run_log_says_that_a_transaction_was_rolled_back(run, make, source: str, monkeypatch) -> None:
    make(run.use(source))
    seen = []
    open_copy = _parsers.open_copy

    def opened(path, callbacks=None):
        seen.append(callbacks)
        return open_copy(path, callbacks)

    monkeypatch.setattr(_parsers, "open_copy", opened)
    run.ingest().assert_success(source)
    assert len(seen) == 1 and seen[0] is not None and hasattr(seen[0], "on_log")


@pytest.mark.parametrize(("change", "lost"), [
    ("UPDATE moz_formhistory SET value = '{long}' WHERE id = 1", "original_value IS NULL"),
    ("UPDATE moz_sources SET source = '{long}'", "notes = 'correlated:moz_formhistory'"),
], ids=["value", "source"])
def test_one_long_text_of_many_deleted_entries(run, change: str, lost: str) -> None:
    execute(_history(run.use(HISTORY)), change.format(long="x" * 1_000_000) + """;
        WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM n WHERE i < 108)
            INSERT INTO moz_deleted_formhistory SELECT i, 0, 'guid1' FROM n;
        DELETE FROM moz_deleted_formhistory WHERE guid = 'gone';
    """)
    run.ingest()
    assert run.rows(f"SELECT COUNT(*), SUM({lost}) FROM deleted_form_history") == [(100, 33)]
    assert "deleted form history: 33 value(s) of kept row(s) not read" in run.inventory[HISTORY][1]
