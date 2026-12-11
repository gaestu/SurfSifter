"""System Summary: Created and Last Connected of network profiles (#187).

Windows writes both in the local time of the system. The report shows the
UTC worked out with the time zone rules of the evidence first and the local
time as read below it; without UTC the local time and why there is none. A
row of an earlier Registry Reader run (without ``timestamp_local``) holds the
local time as read in its value and is shown as local time without UTC.
"""
from __future__ import annotations

import json
import sqlite3

import pytest

from reports.locales import get_translations
from reports.modules.system_summary.module import SystemSummaryModule

PROFILES = "Microsoft\\Windows NT\\CurrentVersion\\NetworkList\\Profiles"


def local_row(guid: str, value_name: str, local: str, utc: str | None, missing: str | None = None) -> tuple:
    extra = {
        "type": f"network:profile_{'created' if value_name == 'DateCreated' else 'last_connected'}",
        "raw_value": "00",
        "timestamp_local": local,
        "timestamp_read_as": "local_time_of_system",
    }
    if utc:
        extra.update(
            timestamp_utc=utc,
            utc_offset_minutes=120,
            time_zone_key_name="W. Europe Standard Time",
            time_zone_rule="Dynamic DST 2007",
            time_zone_source="SOFTWARE\\...\\Dynamic DST",
        )
    else:
        extra["timestamp_utc_missing"] = missing or "time_zone_unknown"
    return extra


@pytest.fixture
def db(tmp_path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(tmp_path / "evidence_profile_times.sqlite"))
    conn.execute("""
        CREATE TABLE os_indicators (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            evidence_id INTEGER NOT NULL,
            type TEXT NOT NULL, name TEXT NOT NULL, value TEXT, path TEXT,
            hive TEXT, confidence TEXT, detected_at_utc TEXT, provenance TEXT,
            extra_json TEXT
        )
    """)
    return conn


def add(conn, evidence_id, ind_type, path, value, extra=None):
    conn.execute(
        "INSERT INTO os_indicators (evidence_id, type, name, value, path, hive, extra_json)"
        " VALUES (?, ?, ?, ?, ?, 'SOFTWARE', ?)",
        (evidence_id, ind_type, ind_type, value, path, json.dumps(extra) if extra else None),
    )


def add_profile(conn, evidence_id, guid, name, created, last_connected):
    key = f"{PROFILES}\\{guid}"
    add(conn, evidence_id, "network:profile_name", f"{key}\\ProfileName", name)
    for ind_type, value_name, row in (
        ("network:profile_created", "DateCreated", created),
        ("network:profile_last_connected", "DateLastConnected", last_connected),
    ):
        value, extra = row
        add(conn, evidence_id, ind_type, f"{key}\\{value_name}", value, extra)


def network(module, conn, evidence_id, locale="en"):
    rows = module._query_indicators(conn, evidence_id)
    return module._build_network(rows, locale, "eu", get_translations(locale))


@pytest.fixture
def filled(db):
    add_profile(
        db, 1, "{A}", "Office",
        ("2024-01-15 09:00:00 UTC (local time of the system: 2024-01-15 10:00:00)",
         local_row("{A}", "DateCreated", "2024-01-15T10:00:00", "2024-01-15T09:00:00+00:00")),
        ("2025-07-01 12:30:15 UTC (local time of the system: 2025-07-01 14:30:15)",
         local_row("{A}", "DateLastConnected", "2025-07-01T14:30:15.250000",
                   "2025-07-01T12:30:15.250000+00:00")),
    )
    add_profile(
        db, 1, "{B}", "Hotel",
        ("2025-03-30 02:30:00 local time of the system (no UTC: ...)",
         local_row("{B}", "DateCreated", "2025-03-30T02:30:00", None, "skipped_hour")),
        ("2025-10-26 02:30:00 local time of the system (no UTC: ...)",
         local_row("{B}", "DateLastConnected", "2025-10-26T02:30:00", None, "repeated_hour")),
    )
    db.commit()
    return db


def test_utc_first_then_the_local_time_as_read(filled):
    data = network(SystemSummaryModule(), filled, 1)
    office = next(p for p in data["profiles"] if p["name"] == "Office")

    assert office["last_connected"] == {
        "utc": "01.07.2025 12:30:15", "local": "01.07.2025 14:30:15", "missing": "",
    }
    assert office["created"]["utc"] == "15.01.2024 09:00:00"
    assert office["created"]["local"] == "15.01.2024 10:00:00"
    assert data["profile_time_zones"] == "W. Europe Standard Time"
    assert data["profile_times_of_earlier_run"] is False


def test_without_utc_the_local_time_and_the_reason(filled):
    data = network(SystemSummaryModule(), filled, 1)
    hotel = next(p for p in data["profiles"] if p["name"] == "Hotel")

    assert hotel["last_connected"] == {
        "utc": "",
        "local": "26.10.2025 02:30:00",
        "missing": "hour repeated at the end of daylight saving time",
    }
    assert hotel["created"]["missing"] == "hour skipped at the start of daylight saving time"


def test_german_reasons(filled):
    hotel = next(
        p for p in network(SystemSummaryModule(), filled, 1, "de")["profiles"]
        if p["name"] == "Hotel"
    )
    assert hotel["last_connected"]["missing"] == "Stunde doppelt am Ende der Sommerzeit"


def test_rows_of_an_earlier_run_are_local_time_without_utc(db):
    # Before #187 the value was the local time as read, and timestamp_utc
    # held that same local time labelled UTC
    old_extra = {"type": "network:profile_last_connected", "raw_value": "00",
                 "timestamp_utc": "2025-07-01T14:30:15.250000+00:00"}
    add_profile(
        db, 1, "{C}", "Old",
        ("2024-01-15 10:00:00", dict(old_extra, timestamp_utc="2024-01-15T10:00:00+00:00")),
        ("2025-07-01 14:30:15", old_extra),
    )
    db.commit()

    data = network(SystemSummaryModule(), db, 1)
    old = data["profiles"][0]

    assert old["last_connected"] == {
        "utc": "", "local": "01.07.2025 14:30:15", "missing": "earlier Registry Reader run",
    }
    assert data["profile_times_of_earlier_run"] is True
    assert data["profile_time_zones"] == ""


def test_an_unreadable_time_is_not_called_an_earlier_run(db):
    # The parser stores the data as hex and no time when the SYSTEMTIME
    # cannot be read (also before #187, then without timestamp_utc)
    unreadable = {"type": "network:profile_created", "raw_value": "00" * 16}
    add_profile(
        db, 1, "{F}", "Broken",
        ("00" * 16, unreadable),
        ("00" * 16, dict(unreadable, type="network:profile_last_connected")),
    )
    db.commit()

    data = network(SystemSummaryModule(), db, 1)

    assert data["profiles"][0]["created"] == {
        "utc": "", "local": "", "data": "00" * 16, "missing": "time not readable (data as hex)",
    }
    assert data["profile_times_of_earlier_run"] is False
    html = render(db)
    assert "local time" not in html.split("profile-time-note")[0]


def render(conn, locale="en") -> str:
    return SystemSummaryModule().render(
        conn, 1, {"sections": ["network"], "_locale": locale, "_date_format": "eu"}
    )


def test_render_names_the_meaning_of_created_and_last_connected(filled):
    html = render(filled)

    assert "01.07.2025 12:30:15 UTC<br>" in html
    assert '<span class="profile-time-local">01.07.2025 14:30:15 local time</span>' in html
    assert "26.10.2025 02:30:00 local time<br>" in html
    assert "no UTC: hour repeated at the end of daylight saving time" in html
    assert (
        "Windows writes Created and Last Connected in the local time of the system. "
        "The first line is UTC, worked out with the time zone rules stored in the "
        "evidence, as set when it was acquired (W. Europe Standard Time); the second "
        "line is the time as written. A time written while the system had another "
        "time zone or daylight saving time setting is off by the difference."
    ) in html


def test_render_german(filled):
    html = render(filled, "de")

    assert "01.07.2025 14:30:15 Ortszeit" in html
    assert "Windows schreibt Erstellt und Zuletzt verbunden in der Ortszeit des Systems." in html


def test_render_without_any_utc_names_no_zone(db):
    add_profile(
        db, 1, "{D}", "Cafe",
        ("x", local_row("{D}", "DateCreated", "2025-02-01T08:00:00", None)),
        ("x", local_row("{D}", "DateLastConnected", "2025-02-02T08:00:00", None)),
    )
    db.commit()

    html = render(db)

    assert "02.02.2025 08:00:00 local time<br>" in html
    assert "no UTC: time zone unknown" in html
    assert "A time is shown as written, with the reason why no UTC could be worked out." in html
    assert " UTC<br>" not in html


def test_a_profile_name_from_the_evidence_is_escaped(db):
    add_profile(
        db, 1, "{E}", "<b>evil</b>",
        ("x", local_row("{E}", "DateCreated", "2025-02-01T08:00:00", None)),
        ("x", local_row("{E}", "DateLastConnected", "2025-02-02T08:00:00", None)),
    )
    db.commit()

    html = render(db)

    assert "<b>evil</b>" not in html
    assert "&lt;b&gt;evil&lt;/b&gt;" in html
