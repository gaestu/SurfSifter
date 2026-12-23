"""Chromium Autofill: tables and rows of Web Data and Login Data that cannot
be read are reported, each table as a part of its own (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.chromium.autofill import ChromiumAutofillExtractor
from extractors.browser.chromium.autofill import _parsers
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    damage_table,
    execute,
    not_read_run,
    set_text_bytes,
    set_value,
)

SOURCE = "Users/A/AppData/Local/Google/Chrome/User Data/Default/{}"
WEB_DATA = SOURCE.format("Web Data")
LOGIN_DATA = SOURCE.format("Login Data")
MALFORMED = "database disk image is malformed"
WHAT = "Chromium Autofill"

# components/autofill/core/browser/webdata and components/search_engines, the
# columns read here; the Edge tables as in databases of Edge
WEB_DATA_SQL = """
    CREATE TABLE autofill (name VARCHAR, value VARCHAR, value_lower VARCHAR,
        date_created INTEGER DEFAULT 0, date_last_used INTEGER DEFAULT 0, count INTEGER DEFAULT 1,
        PRIMARY KEY (name, value));
    CREATE TABLE credit_cards (guid VARCHAR PRIMARY KEY, name_on_card VARCHAR, expiration_month INTEGER,
        expiration_year INTEGER, card_number_encrypted BLOB, date_modified INTEGER NOT NULL DEFAULT 0,
        origin VARCHAR DEFAULT '', use_count INTEGER NOT NULL DEFAULT 0, use_date INTEGER NOT NULL DEFAULT 0,
        billing_address_id VARCHAR, nickname VARCHAR);
    CREATE TABLE keywords (id INTEGER PRIMARY KEY, short_name VARCHAR NOT NULL, keyword VARCHAR NOT NULL,
        favicon_url VARCHAR NOT NULL, url VARCHAR NOT NULL, usage_count INTEGER NOT NULL DEFAULT 0,
        date_created INTEGER DEFAULT 0, last_modified INTEGER DEFAULT 0, last_visited INTEGER DEFAULT 0);
    INSERT INTO autofill VALUES ('city', 'Bern', 'bern', 0, 0, 1), ('mail', 'a@a.example', '', 0, 0, 2);
    INSERT INTO credit_cards (guid, name_on_card, card_number_encrypted) VALUES
        ('card-1', 'A', X'0102'), ('card-2', 'B', X'0304');
    INSERT INTO keywords (id, short_name, keyword, favicon_url, url, usage_count) VALUES
        (1, 'One', 'one.example', '', 'https://one.example/?q=', 5),
        (2, 'Two', 'two.example', '', 'https://two.example/?q=', 1);
"""
ADDRESSES_SQL = """
    CREATE TABLE addresses (guid VARCHAR PRIMARY KEY, use_count INTEGER, use_date INTEGER, date_modified INTEGER);
    CREATE TABLE address_type_tokens (guid VARCHAR, type INTEGER, value VARCHAR, PRIMARY KEY (guid, type));
    INSERT INTO addresses VALUES ('address-1', 7, 0, 0);
    INSERT INTO address_type_tokens VALUES ('address-1', 3, 'Alice'), ('address-1', 5, 'Example');
"""
IBANS_SQL = """
    CREATE TABLE local_ibans (guid VARCHAR PRIMARY KEY, use_count INTEGER, use_date INTEGER,
        value_encrypted VARCHAR, nickname VARCHAR);
    INSERT INTO local_ibans VALUES ('iban-1', 1, 0, X'0506', 'Main');
"""
PROFILES_SQL = """
    CREATE TABLE autofill_profiles (guid VARCHAR PRIMARY KEY, company_name VARCHAR, city VARCHAR,
        date_modified INTEGER, use_count INTEGER);
    INSERT INTO autofill_profiles VALUES ('profile-1', 'Company', 'Bern', 0, 2);
"""
EDGE_SQL = """
    CREATE TABLE autofill_edge_field_values (field_id VARCHAR, value VARCHAR, count INTEGER DEFAULT 1,
        date_created INTEGER DEFAULT 0, date_last_used INTEGER DEFAULT 0, PRIMARY KEY (field_id, value));
    CREATE TABLE autofill_edge_field_client_info (field_id VARCHAR PRIMARY KEY, domain_value VARCHAR,
        label VARCHAR, date_created INTEGER DEFAULT 0);
    CREATE TABLE autofill_edge_block_list (guid VARCHAR PRIMARY KEY, block_value VARCHAR,
        block_value_type INTEGER, attribute_flag UNSIGNED LONG, meta_data VARCHAR, device_model VARCHAR,
        date_created VARCHAR, date_modified INTEGER NOT NULL DEFAULT 0);
    INSERT INTO autofill_edge_field_values VALUES ('11', 'Alice', 1, 1700000000, 0), ('22', 'Bob', 1, 0, 0);
    INSERT INTO autofill_edge_field_client_info VALUES ('11', 'shop.example', 'First name', 0);
    INSERT INTO autofill_edge_block_list VALUES ('block-1', 'a.example', 0, 1, '', '', '1700000000', 0);
"""
LOGINS_SQL = """
    CREATE TABLE logins (origin_url VARCHAR NOT NULL, action_url VARCHAR, username_element VARCHAR,
        username_value VARCHAR, password_element VARCHAR, password_value BLOB, signon_realm VARCHAR NOT NULL,
        date_created INTEGER NOT NULL, blacklisted_by_user INTEGER NOT NULL, times_used INTEGER,
        id INTEGER PRIMARY KEY AUTOINCREMENT);
    INSERT INTO logins (origin_url, username_value, password_value, signon_realm, date_created,
        blacklisted_by_user) VALUES
        ('https://a.example/', 'alice', X'0102', 'https://a.example/', 13300000000000000, 0),
        ('https://b.example/', 'bob', X'0304', 'https://b.example/', 13300000000000000, 0);
"""


def _web_data(path: Path, *more: str) -> Path:
    execute(path, WEB_DATA_SQL + "".join(more))
    return path


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumAutofillExtractor())
    run.copy = run.output_dir / "chrome_Default_web_data"
    run.logins = run.output_dir / "chrome_Default_login_data"
    run.manifest({"extracted_path": run.copy.name, "logical_path": WEB_DATA, "file_type": "web_data"})
    return run


def _use_logins(run) -> None:
    execute(run.logins, LOGINS_SQL)
    run.manifest({"extracted_path": run.logins.name, "logical_path": LOGIN_DATA, "file_type": "login_data"})


TABLES = {
    "autofill": ("name", ["city", "mail"]),
    "credit_cards": ("guid", ["card-1", "card-2"]),
    "search_engines": ("short_name", ["One", "Two"]),
    "autofill_profiles": ("guid", ["profile-1"]),
    "autofill_profile_tokens": ("token_value", ["Alice", "Example"]),
    "autofill_ibans": ("guid", ["iban-1"]),
}


def _assert_kept(run, *left_out: str) -> None:
    """Every table has all its rows, but those of ``left_out`` none."""
    for table, (column, values) in TABLES.items():
        expected = [] if table in left_out else values
        assert run.values(f"SELECT {column} FROM {table}") == expected, table


ALL_SQL = (ADDRESSES_SQL, IBANS_SQL, PROFILES_SQL)


# ------------------------------------------------------------ nothing to report

def test_web_data_that_is_read_in_full(run) -> None:
    _web_data(run.copy, *ALL_SQL)
    run.ingest().assert_success(WEB_DATA)
    _assert_kept(run)
    assert run.rows("SELECT card_number_encrypted FROM credit_cards WHERE guid = 'card-1'") == [(b"\x01\x02",)]
    assert run.rows("SELECT short_name FROM search_engines WHERE is_default = 1") == [("One",)]
    assert run.values("SELECT parent_use_count FROM autofill_profile_tokens") == [7, 7]


def test_tables_that_other_versions_do_not_have_are_no_fault(run) -> None:
    _web_data(run.copy)
    run.ingest().assert_success(WEB_DATA)
    _assert_kept(run, "autofill_profiles", "autofill_profile_tokens", "autofill_ibans")


def test_empty_tables_are_a_success(run) -> None:
    _web_data(run.copy)
    execute(run.copy, "DELETE FROM autofill; DELETE FROM credit_cards; DELETE FROM keywords")
    run.ingest().assert_success(WEB_DATA)


def test_columns_of_other_versions_cost_nothing(run) -> None:
    _web_data(run.copy)
    execute(run.copy, """
        ALTER TABLE autofill DROP COLUMN count; ALTER TABLE autofill DROP COLUMN date_last_used;
        ALTER TABLE credit_cards DROP COLUMN nickname; ALTER TABLE keywords DROP COLUMN last_visited;
    """)
    run.ingest().assert_success(WEB_DATA)
    # The default of the evidence database, as before
    assert run.values("SELECT count FROM autofill") == [1, 1]


def test_login_data_that_is_read_in_full(run) -> None:
    _use_logins(run)
    run.ingest().assert_success(LOGIN_DATA)
    assert run.rows(
        "SELECT username_value, password_value_encrypted, date_created_utc IS NULL FROM credentials ORDER BY id"
    ) == [("alice", b"\x01\x02", 0), ("bob", b"\x03\x04", 0)]


# ------------------------------------------------------------ one table not read

@pytest.mark.parametrize(("table", "part", "lost"), [
    ("autofill", "autofill entries", "autofill"),
    ("credit_cards", "credit cards", "credit_cards"),
    ("keywords", "search engines", "search_engines"),
])
@pytest.mark.parametrize("damage", ["overwritten", "missing"])
def test_a_table_every_version_has_costs_only_itself(run, table: str, part: str, lost: str, damage: str) -> None:
    _web_data(run.copy, *ALL_SQL)
    if damage == "missing":
        execute(run.copy, f"DROP TABLE {table}")
        reason = f"the file has no table {table}"
    else:
        damage_table(run.copy, table)
        reason = f"the query on {table} failed: {MALFORMED}"

    run.ingest().assert_partial(WHAT, WEB_DATA, run.copy, f"{part} not read: {reason}")
    _assert_kept(run, lost)


@pytest.mark.parametrize(("table", "part", "lost"), [
    ("autofill_profiles", "address profiles", "autofill_profiles"),
    ("address_type_tokens", "address details (address_type_tokens)", "autofill_profile_tokens"),
    ("local_ibans", "IBANs (local_ibans)", "autofill_ibans"),
])
def test_a_damaged_table_of_some_versions_costs_only_itself(run, table: str, part: str, lost: str) -> None:
    _web_data(run.copy, *ALL_SQL)
    damage_table(run.copy, table)

    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy, f"{part} not read: the query on {table} failed: {MALFORMED}"
    )
    _assert_kept(run, lost)


def test_two_damaged_tables_are_two_reasons(run) -> None:
    _web_data(run.copy)
    damage_table(run.copy, "autofill")
    damage_table(run.copy, "keywords")
    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy,
        f"autofill entries not read: the query on autofill failed: {MALFORMED}",
        f"search engines not read: the query on keywords failed: {MALFORMED}",
    )


def test_the_details_of_an_address_are_kept_without_its_use(run) -> None:
    _web_data(run.copy, *ALL_SQL)
    damage_table(run.copy, "addresses")
    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy,
        f"use of the addresses (addresses) not read: the query on addresses failed: {MALFORMED}",
    )
    _assert_kept(run)
    assert run.rows("SELECT DISTINCT parent_use_count FROM autofill_profile_tokens") == [(None,)]


# ------------------------------------------------------------ one row, one value

def test_a_detail_without_an_address_is_counted(run) -> None:
    _web_data(run.copy, *ALL_SQL)
    execute(run.copy, "INSERT INTO address_type_tokens VALUES (NULL, 9, 'Nobody'), ('address-1', 'x', 'Type')")
    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy,
        "address details (address_type_tokens): 2 row(s) not read, the first: ValueError: guid is empty",
    )
    _assert_kept(run)


def test_an_entry_without_a_usable_name_is_left_out(run) -> None:
    _web_data(run.copy)
    set_text_bytes(run.copy, "autofill", "name", b"caf\xe9", 1)
    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy,
        "autofill entries: 1 row(s) not read, the first: ValueError: the text of name is not valid UTF-8",
    )
    assert run.values("SELECT name FROM autofill") == ["mail"]


@pytest.mark.parametrize(("table", "column", "part"), [
    ("autofill", "value", "autofill entries"), ("autofill", "date_created", "autofill entries"),
    ("credit_cards", "name_on_card", "credit cards"), ("credit_cards", "use_date", "credit cards"),
    ("keywords", "favicon_url", "search engines"), ("keywords", "last_visited", "search engines"),
])
def test_a_side_value_keeps_the_row(run, table: str, column: str, part: str) -> None:
    _web_data(run.copy)
    set_value(run.copy, table, column, b"\x00\x01", 1)
    run.ingest()
    [reason] = run.run_log_warnings
    assert f"{part}: 1 value(s) of kept row(s) not read, the first: TypeError: {column} is bytes" in reason
    assert run.statuses == ("partial", "partial")
    _assert_kept(run, "autofill_profiles", "autofill_profile_tokens", "autofill_ibans")


def test_the_most_used_search_engine_is_not_named_when_one_was_not_read(run) -> None:
    _web_data(run.copy)
    set_value(run.copy, "keywords", "usage_count", "many", 1)
    run.ingest()
    assert run.rows("SELECT COUNT(*) FROM search_engines WHERE is_default = 1") == [(0,)]


def test_a_login_with_a_damaged_side_value_is_kept(run) -> None:
    _use_logins(run)
    set_value(run.logins, "logins", "date_created", "yesterday", 1)
    set_text_bytes(run.logins, "logins", "username_value", b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, LOGIN_DATA, run.logins,
        "logins: 2 value(s) of kept row(s) not read, the first: TypeError: date_created is str, not a number",
    )
    assert run.values("SELECT origin_url FROM credentials") == ["https://a.example/", "https://b.example/"]


# ------------------------------------------------------------ nothing read

@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "logins"),
                 f"logins not read: the query on logins failed: {MALFORMED}", id="page_overwritten"),
    pytest.param(lambda path: execute(path, "DROP TABLE logins"),
                 "logins not read: the file has no table logins", id="no_table"),
    pytest.param(lambda path: path.write_bytes(b""),
                 "logins not read: the file has no table logins", id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100),
                 "file is not a database", id="not_a_database"),
])
def test_login_data_of_which_nothing_can_be_read(run, damage, note: str) -> None:
    _use_logins(run)
    damage(run.logins)
    run.ingest().assert_file_failed(LOGIN_DATA, run.logins, note)


@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: path.write_bytes(b""),
                 "autofill entries not read: the file has no table autofill", id="zero_bytes"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100),
                 "file is not a database", id="not_a_database"),
])
def test_web_data_of_which_nothing_can_be_read_among_two(run, damage, note: str) -> None:
    damage(run.copy)
    execute(run.logins, LOGINS_SQL)
    run.manifest(
        {"extracted_path": run.copy.name, "logical_path": WEB_DATA, "file_type": "web_data"},
        {"extracted_path": run.logins.name, "logical_path": LOGIN_DATA, "file_type": "login_data"},
    )
    run.ingest().assert_file_failed(WEB_DATA, run.copy, note)
    assert run.inventory[LOGIN_DATA] == ("ok", None)
    assert run.result.counts["credentials"] == 2


def test_a_file_of_an_unknown_type_is_an_error(run) -> None:
    _web_data(run.copy)
    run.manifest({"extracted_path": run.copy.name, "logical_path": WEB_DATA, "file_type": "other"})
    run.ingest().assert_file_failed(WEB_DATA, run.copy, "the type of the file is not known: other")


# ------------------------------------------------------------ Edge

def _use_edge(run) -> None:
    _web_data(run.copy, EDGE_SQL)
    run.manifest({
        "extracted_path": run.copy.name, "logical_path": WEB_DATA, "file_type": "web_data", "browser": "edge",
    })


EDGE_ENTRIES = "SELECT name, value, field_id_hash, notes FROM autofill WHERE field_id_hash IS NOT NULL ORDER BY value"
NO_NAMES = [
    ("11", "Alice", "11", "source:autofill_edge_field_values"),
    ("22", "Bob", "22", "source:autofill_edge_field_values"),
]


def test_the_tables_of_edge_that_are_read_in_full(run) -> None:
    _use_edge(run)
    run.ingest().assert_success(WEB_DATA)
    assert run.rows(EDGE_ENTRIES) == [
        ("First name", "Alice", "11",
         "source:autofill_edge_field_values; domain:shop.example; field_id_hash:11"),
        NO_NAMES[1],
    ]
    assert run.values("SELECT block_value FROM autofill_block_list") == ["a.example"]


@pytest.mark.parametrize(("make_unusable", "error"), [
    (lambda path: set_value(path, "autofill_edge_block_list", "date_created", b"\x01", 1),
     "TypeError: date_created is bytes, not a text or a number"),
    (lambda path: set_text_bytes(path, "autofill_edge_block_list", "date_created", b"\xff1", 1),
     "ValueError: the text of date_created is not valid UTF-8"),
    (lambda path: set_value(path, "autofill_edge_block_list", "date_created", "abc", 1),
     "ValueError: date_created is a text and not a time"),
    (lambda path: set_value(path, "autofill_edge_block_list", "date_created", "1" * 5000, 1),
     "ValueError: date_created is a text and not a time"),
], ids=["blob", "undecoded", "no_time", "too_long"])
def test_a_blocked_site_with_an_unusable_time_is_kept(run, make_unusable, error: str) -> None:
    _use_edge(run)
    make_unusable(run.copy)
    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy, f"block list of Edge: 1 value(s) of kept row(s) not read, the first: {error}"
    )
    assert run.rows("SELECT block_value, date_created_utc FROM autofill_block_list") == [("a.example", None)]


def test_a_table_whose_name_cannot_be_read_costs_nothing(run) -> None:
    """The search for unknown tables only serves the schema warnings."""
    _web_data(run.copy, *ALL_SQL)
    execute(run.copy, "CREATE TABLE zzzzmarker (a)")
    run.copy.write_bytes(run.copy.read_bytes().replace(b"zzzzmarker", b"\xff\xfezzmarker"))
    run.ingest().assert_success(WEB_DATA)
    _assert_kept(run)


def test_the_field_names_of_edge_cost_no_entry(run) -> None:
    _use_edge(run)
    damage_table(run.copy, "autofill_edge_field_client_info")
    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy,
        f"field names of Edge not read: the query on autofill_edge_field_client_info failed: {MALFORMED}",
    )
    assert run.rows(EDGE_ENTRIES) == NO_NAMES


@pytest.mark.parametrize(("table", "part"), [
    ("autofill_edge_field_values", "autofill entries of Edge"),
    ("autofill_edge_block_list", "block list of Edge"),
])
def test_a_damaged_table_of_edge_costs_only_itself(run, table: str, part: str) -> None:
    _use_edge(run)
    damage_table(run.copy, table)
    run.ingest().assert_partial(
        WHAT, WEB_DATA, run.copy, f"{part} not read: the query on {table} failed: {MALFORMED}"
    )
    assert run.values("SELECT name FROM autofill WHERE field_id_hash IS NULL") == ["city", "mail"]


# ------------------------------------------------------------ the parsers alone

@pytest.mark.parametrize(("parse", "table"), [
    (_parsers.parse_autofill_table, "autofill"),
    (_parsers.parse_credit_cards_table, "credit_cards"),
    (_parsers.parse_keywords_table, "keywords"),
    (_parsers.parse_all_token_tables, "address_type_tokens"),
    (_parsers.parse_all_token_tables, "addresses"),
    (_parsers.parse_iban_tables, "local_ibans"),
    (_parsers.parse_autofill_profiles_table, "autofill_profiles"),
    (_parsers.parse_edge_autofill_field_values, "autofill_edge_field_client_info"),
    (_parsers.parse_edge_autofill_block_list, "autofill_edge_block_list"),
])
def test_without_unread_parts_the_parsers_are_strict(tmp_path: Path, parse, table: str) -> None:
    path = _web_data(tmp_path / "Web Data", *ALL_SQL, EDGE_SQL)
    damage_table(path, table)
    conn = sqlite3.connect(path)
    try:
        with pytest.raises(PartNotRead):
            parse(conn, "chrome", {"logical_path": WEB_DATA}, "run", "by")
    finally:
        conn.close()


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _web_data(run.output_dir / f"Web Data\n{FORGED}\x1b[2J")
    damage_table(run.copy, "keywords")
    run.manifest({
        "extracted_path": run.copy.name, "logical_path": f"{WEB_DATA}\n{FORGED}\x1b[31m", "file_type": "web_data",
    })
    assert_one_line_in_every_log(run, "search engines not read")
