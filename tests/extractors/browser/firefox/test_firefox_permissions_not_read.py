"""Firefox Permissions: what of permissions.sqlite and content-prefs.sqlite
cannot be read is reported (#233)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from extractors._shared.unread_parts import PartNotRead
from extractors.browser.firefox.permissions import FirefoxPermissionsExtractor
from extractors.browser.firefox.permissions._parsers import parse_content_prefs_file, parse_permissions_file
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
PERMISSIONS = PROFILE + "permissions.sqlite"
SETTINGS = PROFILE + "content-prefs.sqlite"
MALFORMED = "database disk image is malformed"
WHAT = "Firefox Permissions"
WHAT_SETTINGS = "Firefox Site Settings"
MS = 1_700_000_000_000


def _permissions(path: Path, *, rows: int = 3) -> Path:
    """extensions/permissions/PermissionManager.cpp, CreateTable."""
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE moz_perms ( id INTEGER PRIMARY KEY,origin TEXT,type TEXT,permission INTEGER"
        ",expireType INTEGER,expireTime INTEGER,modificationTime INTEGER)"
    )
    conn.executemany(
        "INSERT INTO moz_perms VALUES (?, ?, 'geo', 1, 0, 0, ?)",
        [(n, f"https://site{n}.example", MS + n) for n in range(1, rows + 1)],
    )
    conn.commit()
    conn.close()
    return path


def _settings(path: Path) -> Path:
    """toolkit/components/contentprefs/ContentPrefService2.sys.mjs, #schema."""
    execute(path, """
        CREATE TABLE groups (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE settings (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE prefs (id INTEGER PRIMARY KEY, groupID INTEGER REFERENCES groups(id),
            settingID INTEGER NOT NULL REFERENCES settings(id), value BLOB, timestamp INTEGER NOT NULL DEFAULT 0);
        INSERT INTO groups VALUES (1, 'a.example'), (2, 'b.example');
        INSERT INTO settings VALUES (1, 'browser.content.full-zoom'), (2, 'spellcheck.lang');
        INSERT INTO prefs VALUES (1, 1, 1, 1.5, 1700000000.25), (2, 2, 2, 'de-CH', 1700000000),
            (3, NULL, 1, 1.25, 1700000000);
    """)
    return path


def _entry(copy: Path, source: str, file_type: str = "permissions_sqlite") -> dict:
    return {"browser": "firefox", "profile": "p.default", "extracted_path": copy.name, "logical_path": source,
            "file_type": file_type}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxPermissionsExtractor())
    run.copy = run.output_dir / "permissions.sqlite"
    run.manifest(_entry(run.copy, PERMISSIONS))
    return run


@pytest.fixture
def settings_run(run):
    run.copy = _settings(run.output_dir / "content-prefs.sqlite")
    run.manifest(_entry(run.copy, SETTINGS, "content_prefs_sqlite"))
    return run


def _origins(run) -> list:
    return run.values("SELECT origin FROM site_permissions")


ALL = [f"https://site{n}.example" for n in (1, 2, 3)]


# ------------------------------------------------------------ permissions.sqlite

@pytest.mark.parametrize("rows", [3, 0])
def test_permissions_that_are_read_in_full(run, rows: int) -> None:
    _permissions(run.copy, rows=rows)
    run.ingest().assert_success(PERMISSIONS)
    assert _origins(run) == ALL[:rows]


def test_the_names_of_values_and_ends(run) -> None:
    """nsIPermissionManager.idl and nsICookiePermission.idl."""
    _permissions(run.copy, rows=0)
    execute(run.copy, f"""
        INSERT INTO moz_perms VALUES (1, 'https://1', 'cookie', 8, 1, 0, {MS}), (2, 'https://2', 'cookie', 1, 2, {MS}, 0),
            (3, 'https://3', 'cookie', 2, 4, 0, 0), (4, 'https://4', 'https-only-load-insecure', 10, 9, 0, 0),
            (5, 'https://5', 'cookie', 1, 0, 0, 0);
    """)
    run.ingest().assert_success(PERMISSIONS)
    assert run.rows("SELECT permission_value, expires_type, expires_at_utc FROM site_permissions ORDER BY origin") == [
        ("allow_session", "session", None), ("allow", "expiring", "2023-11-14T22:13:20+00:00"),
        ("block", "session_tab", None), ("allow", "unknown_9", None), ("allow", "permanent", None),
    ]


def test_the_table_of_firefox_before_42(run) -> None:
    execute(run.copy, """
        CREATE TABLE moz_hosts (id INTEGER PRIMARY KEY, host TEXT, type TEXT, permission INTEGER, expireType INTEGER,
            expireTime INTEGER, modificationTime INTEGER, appId INTEGER, isInBrowserElement INTEGER);
        INSERT INTO moz_hosts VALUES (1, 'old.example', 'popup', 1, 0, 0, 0, 0, 0);
    """)
    run.ingest().assert_success(PERMISSIONS)
    assert _origins(run) == ["old.example"]


def test_the_old_table_beside_the_new_one_is_a_backup(run) -> None:
    _permissions(run.copy, rows=1)
    execute(run.copy, """
        CREATE TABLE moz_hosts (id INTEGER PRIMARY KEY, host TEXT, type TEXT, permission INTEGER);
        INSERT INTO moz_hosts VALUES (1, 'site1.example', 'geo', 1);
    """)
    run.ingest().assert_success(PERMISSIONS)
    assert _origins(run) == ALL[:1]


@pytest.mark.parametrize("columns", [("modificationTime",), ("modificationTime", "expireTime", "expireType")])
def test_a_permission_from_before_a_column(run, columns) -> None:
    _permissions(run.copy)
    for column in columns:
        execute(run.copy, f"ALTER TABLE moz_perms DROP COLUMN {column}")
    run.ingest().assert_success(PERMISSIONS)
    assert run.rows("SELECT DISTINCT granted_at_utc, expires_at_utc, expires_type, notes FROM site_permissions") == [
        (None, None, "permanent", None)
    ]


@pytest.mark.parametrize("column", ["origin", "type"])
def test_a_permission_without_a_usable_site_or_type_is_left_out(run, column: str) -> None:
    _permissions(run.copy)
    set_text_bytes(run.copy, "moz_perms", column, b"caf\xe9", 2)
    run.ingest().assert_partial(
        WHAT, PERMISSIONS, run.copy,
        f"permissions: 1 row(s) not read, the first: ValueError: the text of {column} is not valid UTF-8",
    )
    assert _origins(run) == [ALL[0], ALL[2]]


@pytest.mark.parametrize("column", ["permission", "expireType", "expireTime", "modificationTime"])
def test_a_number_that_cannot_be_used_keeps_the_permission(run, column: str) -> None:
    _permissions(run.copy)
    set_value(run.copy, "moz_perms", column, "abc", 2)
    run.ingest().assert_partial(
        WHAT, PERMISSIONS, run.copy,
        f"permissions: 1 value(s) of kept row(s) not read, the first: TypeError: {column.lower()} is str, not a number",
    )
    assert _origins(run) == ALL


def _damage_last_leaf(path: Path, text: bytes) -> None:
    """Overwrite the last page that holds ``text``."""
    data = path.read_bytes()
    page = data.rindex(text) // 4096
    with open(path, "r+b") as handle:
        handle.seek(page * 4096)
        handle.write(b"\xff" * 4096)


def test_reading_permissions_that_stops_keeps_the_rows_before(run) -> None:
    _permissions(run.copy, rows=300)
    _damage_last_leaf(run.copy, b"https://site300.example")
    run.ingest()
    found = len(_origins(run))
    assert 0 < found < 300
    run.assert_partial(
        WHAT, PERMISSIONS, run.copy,
        f"permissions not read in full: reading moz_perms stopped after {found} row(s): {MALFORMED}",
    )


def test_tags_stay_on_permissions_whose_names_were_wrong(run) -> None:
    _permissions(run.copy, rows=2)
    set_value(run.copy, "moz_perms", "expireType", 2, 1)
    set_value(run.copy, "moz_perms", "expireType", 2, 2)
    run.ingest()
    assert_tags_stay(
        run, "site_permission", "site_permissions", "expires_type = 'session', permission_value = 'unknown_1'"
    )
    assert run.rows("SELECT DISTINCT expires_type, permission_value FROM site_permissions") == [("expiring", "allow")]


@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "moz_perms"),
                 f"permissions not read: the query on moz_perms failed: {MALFORMED}", id="page_overwritten"),
    pytest.param(lambda path: execute(path, "DROP TABLE moz_perms"),
                 "permissions not read: the file has no table moz_perms and no table moz_hosts", id="no_table"),
    pytest.param(lambda path: execute(path, "ALTER TABLE moz_perms DROP COLUMN origin"),
                 "permissions not read: the table moz_perms has no column origin", id="no_origin"),
    pytest.param(lambda path: path.write_bytes(b"no database " * 100), "file is not a database", id="not_a_database"),
])
def test_permissions_of_which_nothing_can_be_read_beside_site_settings(run, damage, note: str) -> None:
    damage(_permissions(run.copy))
    settings = _settings(run.output_dir / "content-prefs.sqlite")
    run.manifest(_entry(run.copy, PERMISSIONS), _entry(settings, SETTINGS, "content_prefs_sqlite"))

    run.ingest().assert_file_failed(PERMISSIONS, run.copy, note)

    assert run.inventory[SETTINGS] == ("ok", None)
    assert _origins(run) == ["", "a.example", "b.example"]


# ------------------------------------------------------------ content-prefs.sqlite

def test_site_settings_that_are_read_in_full(settings_run) -> None:
    settings_run.ingest().assert_success(SETTINGS)
    assert settings_run.rows(
        "SELECT origin, raw_type, permission_value, granted_at_utc FROM site_permissions ORDER BY origin"
    ) == [
        ("", "browser.content.full-zoom", "125%", "2023-11-14T22:13:20+00:00"),
        ("a.example", "browser.content.full-zoom", "150%", "2023-11-14T22:13:20.250000+00:00"),
        ("b.example", "spellcheck.lang", "de-CH", "2023-11-14T22:13:20+00:00"),
    ]


@pytest.mark.parametrize("setting", [1, 2])
@pytest.mark.parametrize("value", ["9e999", "-9e999"])
def test_an_infinite_value_costs_no_setting(settings_run, value: str, setting: int) -> None:
    execute(settings_run.copy, f"UPDATE prefs SET value = {value} WHERE id = {setting}")
    settings_run.ingest().assert_partial(
        WHAT_SETTINGS, SETTINGS, settings_run.copy,
        "site settings: 1 value(s) of kept row(s) not read, the first: "
        f"ValueError: value is {float(value)}, no number",
    )
    assert _origins(settings_run) == ["", "a.example", "b.example"]


@pytest.mark.parametrize(("table", "part", "origins", "names"), [
    ("groups", "sites of the site settings", ["", "", ""],
     ["browser.content.full-zoom", "browser.content.full-zoom", "spellcheck.lang"]),
    ("settings", "names of the site settings", ["", "a.example", "b.example"], ["unknown"] * 3),
])
def test_the_names_are_read_independently_of_the_settings(settings_run, table, part, origins, names) -> None:
    damage_table(settings_run.copy, table)
    settings_run.ingest().assert_partial(
        WHAT_SETTINGS, SETTINGS, settings_run.copy, f"{part} not read: the query on {table} failed: {MALFORMED}",
    )
    assert _origins(settings_run) == origins
    assert settings_run.values("SELECT raw_type FROM site_permissions") == names


def test_a_file_without_a_site_setting(settings_run) -> None:
    execute(settings_run.copy, "DELETE FROM prefs")
    settings_run.ingest().assert_success(SETTINGS)
    assert _origins(settings_run) == []


def test_a_setting_from_before_the_time(settings_run) -> None:
    """``timestamp`` came with version 4 of the database."""
    execute(settings_run.copy, "ALTER TABLE prefs DROP COLUMN timestamp")
    settings_run.ingest().assert_success(SETTINGS)
    assert settings_run.rows("SELECT DISTINCT granted_at_utc FROM site_permissions") == [(None,)]
    assert _origins(settings_run) == ["", "a.example", "b.example"]


def test_reading_site_settings_that_stops_keeps_the_rows_before(settings_run) -> None:
    execute(settings_run.copy, """
        WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM n WHERE i < 400)
            INSERT INTO prefs SELECT i, 1, 2, 'value ' || i || '.', 0 FROM n;
    """)
    _damage_last_leaf(settings_run.copy, b"value 400.")
    settings_run.ingest()
    found = len(_origins(settings_run))
    assert 3 < found < 394
    settings_run.assert_partial(
        WHAT_SETTINGS, SETTINGS, settings_run.copy,
        f"site settings not read in full: reading prefs stopped after {found} row(s): {MALFORMED}",
    )


def test_one_long_site_name_of_many_settings_has_a_limit(settings_run) -> None:
    execute(settings_run.copy, f"""
        UPDATE groups SET name = '{"x" * 1_000_000}' WHERE id = 1;
        WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM n WHERE i < 108)
            INSERT INTO prefs SELECT i, 1, 2, 'x', 0 FROM n;
    """)
    settings_run.ingest().assert_partial(
        WHAT_SETTINGS, SETTINGS, settings_run.copy,
        "site settings: 33 row(s) not read, the first: ValueError: the long texts of the file are together more "
        "than 67108864 characters",
    )


def test_a_setting_whose_site_is_not_there(settings_run) -> None:
    execute(settings_run.copy, "DELETE FROM groups WHERE id = 2")
    settings_run.ingest().assert_partial(
        WHAT_SETTINGS, SETTINGS, settings_run.copy,
        "site settings: 1 value(s) of kept row(s) not read, the first: "
        "ValueError: groups has no row for a site setting",
    )
    assert _origins(settings_run) == ["", "", "a.example"]


@pytest.mark.parametrize(("damage", "note"), [
    pytest.param(lambda path: damage_table(path, "prefs"),
                 f"site settings not read: the query on prefs failed: {MALFORMED}", id="page_overwritten"),
    pytest.param(lambda path: execute(path, "DROP TABLE prefs"),
                 "site settings not read: the file has no table prefs", id="no_table"),
])
def test_site_settings_of_which_nothing_can_be_read(settings_run, damage, note: str) -> None:
    damage(settings_run.copy)
    settings_run.ingest().assert_file_failed(SETTINGS, settings_run.copy, note)


@pytest.mark.parametrize(("make", "parse", "damage"), [
    (_permissions, parse_permissions_file, lambda path: damage_table(path, "moz_perms")),
    (_permissions, parse_permissions_file, lambda path: set_value(path, "moz_perms", "origin", b"\x00", 2)),
    (_permissions, parse_permissions_file, lambda path: set_value(path, "moz_perms", "permission", "abc", 2)),
    (_settings, parse_content_prefs_file, lambda path: damage_table(path, "groups")),
    (_settings, parse_content_prefs_file, lambda path: execute(path, "UPDATE prefs SET value = 9e999")),
    (_settings, parse_content_prefs_file, lambda path: execute(path, "DELETE FROM settings")),
], ids=["damaged", "row", "value", "names", "infinite", "no_name"])
def test_without_unread_parts_the_parsers_are_strict(tmp_path: Path, make, parse, damage) -> None:
    path = make(tmp_path / "copy.sqlite")
    damage(path)
    with pytest.raises(PartNotRead):
        parse(path, {"logical_path": "x"}, "run", "test")


def test_the_warning_is_one_line_in_every_log(run) -> None:
    run.copy = _permissions(run.output_dir / f"permissions\n{FORGED}\x1b[2J")
    set_value(run.copy, "moz_perms", "permission", b"\x00", 1)
    run.manifest(_entry(run.copy, f"{PERMISSIONS}\n{FORGED}\x1b[31m"))
    assert_one_line_in_every_log(run, "permissions: 1 value(s) of kept row(s) not read")
