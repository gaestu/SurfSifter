"""Tests for the Browser History report module's tag filter (#140).

The History tab tags its rows with ``BrowserHistoryTableModel.ARTIFACT_TYPE``;
the report module must read tags of that same type.
"""
from __future__ import annotations

import sqlite3

import pytest

from app.features.browser_inventory.history.model import BrowserHistoryTableModel
from core.database import DatabaseManager
from core.database.helpers.tags import get_or_create_tag, insert_tag_association
from reports.modules.browser_history import BrowserHistoryModule

EVIDENCE_ID = 1
TAGGED_URL = "https://tagged.example.com/"
UNTAGGED_URL = "https://untagged.example.com/"


@pytest.fixture
def evidence_db(tmp_path) -> sqlite3.Connection:
    """Migrated evidence DB with one tagged and one untagged history row."""
    case_path = tmp_path / "case"
    case_path.mkdir()
    case_db_path = case_path / "CASE-1_surfsifter.sqlite"
    case_conn = sqlite3.connect(case_db_path)
    case_conn.execute(
        """
        CREATE TABLE IF NOT EXISTS evidences (
            id INTEGER PRIMARY KEY,
            label TEXT NOT NULL,
            source_path TEXT NOT NULL,
            evidence_slug TEXT NOT NULL
        )
        """
    )
    case_conn.execute(
        "INSERT INTO evidences (id, label, source_path, evidence_slug) "
        "VALUES (1, 'EV-001', '/test.E01', 'ev-001')"
    )
    case_conn.commit()
    case_conn.close()

    conn = DatabaseManager(case_path, case_db_path=case_db_path).get_evidence_conn(
        EVIDENCE_ID, label="EV-001"
    )
    for url, ts in ((TAGGED_URL, "2024-01-02T10:00:00"), (UNTAGGED_URL, "2024-01-01T10:00:00")):
        conn.execute(
            "INSERT INTO browser_history (evidence_id, url, title, ts_utc, browser) "
            "VALUES (?, ?, ?, ?, 'chrome')",
            (EVIDENCE_ID, url, url, ts),
        )
    tagged_id = conn.execute(
        "SELECT id FROM browser_history WHERE url = ?", (TAGGED_URL,)
    ).fetchone()[0]
    tag_id = get_or_create_tag(conn, EVIDENCE_ID, "relevant")
    insert_tag_association(
        conn, tag_id, EVIDENCE_ID, BrowserHistoryTableModel.ARTIFACT_TYPE, tagged_id
    )
    conn.commit()
    return conn


def _urls(module: BrowserHistoryModule, conn: sqlite3.Connection, tag_filter: str) -> list[str]:
    query, params = module._build_query(EVIDENCE_ID, tag_filter, "visit_time_desc")
    return [row["url"] for row in conn.execute(query, params).fetchall()]


def test_tag_filter_lists_tags_used_on_history_entries(evidence_db):
    options = BrowserHistoryModule().get_dynamic_options("tag_filter", evidence_db)
    assert options == [
        (BrowserHistoryModule.ALL, "All"),
        (BrowserHistoryModule.ANY_TAG, "Any Tag"),
        ("relevant", "relevant"),
    ]


@pytest.mark.parametrize(
    ("tag_filter", "expected"),
    [
        (BrowserHistoryModule.ALL, [TAGGED_URL, UNTAGGED_URL]),
        (BrowserHistoryModule.ANY_TAG, [TAGGED_URL]),
        ("relevant", [TAGGED_URL]),
    ],
)
def test_tag_filter_returns_entries_tagged_by_the_history_tab(evidence_db, tag_filter, expected):
    assert _urls(BrowserHistoryModule(), evidence_db, tag_filter) == expected


def test_render_any_tag_shows_tagged_entry(evidence_db):
    html = BrowserHistoryModule().render(
        evidence_db, EVIDENCE_ID, {"tag_filter": BrowserHistoryModule.ANY_TAG}
    )
    assert TAGGED_URL in html
    assert UNTAGGED_URL not in html


def test_tags_of_another_type_are_ignored(evidence_db):
    """A tag on the same row id with another artifact type is not a history tag."""
    tag_id = get_or_create_tag(evidence_db, EVIDENCE_ID, "other")
    untagged_id = evidence_db.execute(
        "SELECT id FROM browser_history WHERE url = ?", (UNTAGGED_URL,)
    ).fetchone()[0]
    insert_tag_association(evidence_db, tag_id, EVIDENCE_ID, "history", untagged_id)
    evidence_db.commit()

    module = BrowserHistoryModule()
    option_values = [value for value, _ in module.get_dynamic_options("tag_filter", evidence_db)]
    assert "other" not in option_values
    assert _urls(module, evidence_db, BrowserHistoryModule.ANY_TAG) == [TAGGED_URL]
    assert _urls(module, evidence_db, "other") == []
