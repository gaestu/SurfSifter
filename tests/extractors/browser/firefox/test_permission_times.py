"""Firefox Permissions: the times of permissions.sqlite are milliseconds, those
of content-prefs.sqlite seconds (#256).

The tables and the units are those of Firefox's source:

- ``moz_perms``: extensions/permissions/PermissionManager.cpp, ``CreateTable``
  and ``#define EXPIRY_NOW PR_Now() / 1000`` (``PR_Now`` gives microseconds)
- ``prefs``: toolkit/components/contentprefs/ContentPrefService2.sys.mjs,
  ``stmt.params.now = Date.now() / 1000``, "Storage in seconds, API in ms. 0
  for migrated values."
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from unittest.mock import MagicMock

from extractors._shared.unread_parts import UnreadParts
from extractors.browser.firefox.permissions._parsers import parse_content_prefs_file, parse_permissions_file
from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import registry

ENTRY = {"browser": "firefox", "profile": "p.default", "logical_path": "x"}
NOON = "2023-11-14T12:00:00+00:00"
NOON_S = 1_699_963_200

ODD_TIMES = [2**63 - 1, -(2**63), -1, float("inf"), float("-inf"), 10.0**300, "yesterday", "", b"\xff\x00", None]


def _not_read(path: Path) -> UnreadParts:
    return UnreadParts("Firefox", "x", path)


def _values_not_read(part: str, count: int, column: str) -> list:
    """The texts and the blob of ``ODD_TIMES`` are values not read (#233)."""
    return [f"{part}: {count} value(s) of kept row(s) not read, the first: TypeError: {column} is str, not a number"]


def _permissions(tmp_path: Path, times) -> tuple[list, list]:
    """The records of one row per (expireTime, modificationTime), and what was not read."""
    path = tmp_path / "permissions.sqlite"
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE moz_perms ( id INTEGER PRIMARY KEY,origin TEXT,type TEXT,permission INTEGER"
        ",expireType INTEGER,expireTime INTEGER,modificationTime INTEGER)"
    )
    conn.executemany(
        "INSERT INTO moz_perms (origin, type, permission, expireType, expireTime, modificationTime) "
        "VALUES (?, 'geo', 1, 1, ?, ?)",
        [(f"https://site{number}.example", *pair) for number, pair in enumerate(times)],
    )
    conn.commit()
    conn.close()
    unread = _not_read(path)
    return parse_permissions_file(path, ENTRY, "run", "test", unread=unread), unread.reasons


def _content_prefs(tmp_path: Path, timestamps) -> tuple[list, list]:
    path = tmp_path / "content-prefs.sqlite"
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE groups (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE settings (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE prefs (id INTEGER PRIMARY KEY, groupID INTEGER REFERENCES groups(id),
            settingID INTEGER NOT NULL REFERENCES settings(id), value BLOB, timestamp INTEGER NOT NULL DEFAULT 0);
        INSERT INTO groups VALUES (1, 'a.example');
        INSERT INTO settings VALUES (1, 'browser.content.full-zoom');
    """)
    conn.executemany(
        "INSERT INTO prefs (groupID, settingID, value, timestamp) VALUES (1, 1, 1.5, ?)",
        [(value,) for value in timestamps],
    )
    conn.commit()
    conn.close()
    unread = _not_read(path)
    return parse_content_prefs_file(path, ENTRY, "run", "test", unread=unread), unread.reasons


def test_the_times_of_a_permission_are_milliseconds(tmp_path) -> None:
    [record], errors = _permissions(tmp_path, [(NOON_S * 1000 + 3_600_000, NOON_S * 1000 + 123)])
    assert record["granted_at_utc"] == "2023-11-14T12:00:00.123000+00:00"
    assert record["expires_at_utc"] == "2023-11-14T13:00:00+00:00"
    assert errors == []


def test_a_permission_without_an_end_and_one_from_before_the_column(tmp_path) -> None:
    """Firefox writes 0 for both."""
    [record], _ = _permissions(tmp_path, [(0, 0)])
    assert (record["granted_at_utc"], record["expires_at_utc"]) == (None, None)


def test_an_odd_time_costs_no_permission(tmp_path) -> None:
    times = [(odd, odd) for odd in ODD_TIMES] + [(0, NOON_S * 1000)]
    records, errors = _permissions(tmp_path, times)
    assert [record["origin"] for record in records] == [f"https://site{n}.example" for n in range(len(times))]
    assert [(r["granted_at_utc"], r["expires_at_utc"]) for r in records[:-1]] == [(None, None)] * len(ODD_TIMES)
    assert records[-1]["granted_at_utc"] == NOON
    # An end that cannot be used is not the same as none (NULL and 0)
    assert [record["notes"] for record in records] == ["end time not usable"] * 9 + [None, None]
    assert errors == _values_not_read("permissions", 6, "expiretime")


def test_the_time_of_a_site_setting_is_in_seconds_with_a_fraction(tmp_path) -> None:
    records, errors = _content_prefs(tmp_path, [NOON_S, NOON_S + 0.123, 0])
    assert [record["granted_at_utc"] for record in records] == [NOON, "2023-11-14T12:00:00.123000+00:00", None]
    assert errors == []


def test_an_odd_time_costs_no_site_setting(tmp_path) -> None:
    # NOT NULL in this table
    odd = [value for value in ODD_TIMES if value is not None]
    records, errors = _content_prefs(tmp_path, [*odd, NOON_S])
    assert [record["granted_at_utc"] for record in records] == [None] * len(odd) + [NOON]
    assert errors == _values_not_read("site settings", 3, "timestamp")


def test_the_times_reach_the_database(tmp_path, evidence_db, monkeypatch) -> None:
    FIXTURES["firefox_permissions"].build(tmp_path, monkeypatch)
    callbacks = MagicMock()
    callbacks.is_cancelled.return_value = False
    type(registry().get("firefox_permissions"))().run_ingestion(
        tmp_path, evidence_db, 1, {"evidence_id": 1, "evidence_label": "evidence"}, callbacks
    )
    times = evidence_db.execute("SELECT origin, granted_at_utc FROM site_permissions ORDER BY origin").fetchall()
    assert [tuple(row) for row in times] == [
        (origin, "2023-11-14T22:13:20+00:00") for origin in ("a.example", "https://a.example", "https://b.example")
    ]
