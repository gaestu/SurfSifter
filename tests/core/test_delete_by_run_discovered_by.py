"""delete_*_by_run(..., discovered_by=...) deletes only some extractors' rows (#132).

Several extractors can write rows under one run ID: the four IE/Edge Legacy
WebCache extractors ingest one manifest, Safari and Chromium extractors fall
back to "unknown" or "" without a run ID in the manifest, and Firefox Cache
uses the Run All batch run ID. ``discovered_by`` limits a delete to the rows
whose ``discovered_by`` equals one of the given names or starts with
``<name>:``.
"""
from __future__ import annotations

import pytest

from core.database import (
    DatabaseManager,
    delete_bookmarks_by_run,
    delete_browser_downloads_by_run,
    delete_browser_history_by_run,
    delete_closed_tabs_by_run,
    delete_cookies_by_run,
    delete_discoveries_by_run,
    delete_emails_by_run,
    delete_session_form_data_by_run,
    delete_session_tab_history_by_run,
    delete_session_tabs_by_run,
    delete_session_windows_by_run,
    delete_sessions_by_run,
    delete_urls_by_run,
)
from core.database.helpers.browser_search_terms import delete_search_terms_by_run
from core.database.helpers.generic import delete_by_run, discovered_by_condition
from core.database.schema import TABLE_SCHEMAS

SESSION_TABLES = ("session_windows", "session_tabs", "session_tab_history", "closed_tabs", "session_form_data")

# (helper, table)
HELPERS = [
    (delete_urls_by_run, "urls"),
    (delete_browser_history_by_run, "browser_history"),
    (delete_search_terms_by_run, "browser_search_terms"),
    (delete_cookies_by_run, "cookies"),
    (delete_bookmarks_by_run, "bookmarks"),
    (delete_browser_downloads_by_run, "browser_downloads"),
    (delete_emails_by_run, "emails"),
    (delete_session_windows_by_run, "session_windows"),
    (delete_session_tabs_by_run, "session_tabs"),
    (delete_session_tab_history_by_run, "session_tab_history"),
    (delete_closed_tabs_by_run, "closed_tabs"),
    (delete_session_form_data_by_run, "session_form_data"),
    (delete_discoveries_by_run, "image_discoveries"),
]

# discovered_by values as the extractors write them
OWN = ["ie_history:v0.4.0-beta:run_a", "ie_history"]
OTHERS = [
    "ie_cache_metadata:v0.4.0-beta:run_a",
    "ie_historyx:v0.4.0-beta:run_a",  # longer name with the same start
    "IE_HISTORY:v0.4.0-beta:run_a",  # the match is case-sensitive
    "xie_history:v0.4.0-beta:run_a",
    "",
    None,
]


@pytest.fixture
def conn(tmp_path):
    case_folder = tmp_path / "case"
    case_folder.mkdir()
    manager = DatabaseManager(case_folder, case_db_path=case_folder / "test_surfsifter.sqlite")
    connection = manager.get_evidence_conn(1, "test_evidence")
    yield connection
    manager.close_all()


def _add(conn, table, evidence_id, run_id, discovered_by):
    """Insert a row with dummy values for the NOT NULL columns."""
    values = {"evidence_id": evidence_id, "run_id": run_id, "discovered_by": discovered_by}
    if table == "image_discoveries":
        values["image_id"] = _image(conn, evidence_id)
    for _cid, name, decl, notnull, default, pk in conn.execute(f"PRAGMA table_info({table})"):
        if pk or name in values or not notnull or default is not None:
            continue
        values[name] = 1 if "INT" in (decl or "").upper() else f"value-{len(values)}"
    if table == "image_discoveries":
        # unique key (evidence, image, discovered_by, run, path, ...)
        values["fs_path"] = f"/p/{conn.execute('SELECT COUNT(*) FROM image_discoveries').fetchone()[0]}"
    columns = ", ".join(values)
    conn.execute(
        f"INSERT INTO {table} ({columns}) VALUES ({', '.join('?' for _ in values)})",
        list(values.values()),
    )
    conn.commit()


def _image(conn, evidence_id):
    count = conn.execute("SELECT COUNT(*) FROM images").fetchone()[0]
    cursor = conn.execute(
        "INSERT INTO images (evidence_id, rel_path, filename, sha256, first_discovered_by) VALUES (?, ?, ?, ?, ?)",
        (evidence_id, f"img{count}.jpg", f"img{count}.jpg", f"{count:064d}", "test"),
    )
    return cursor.lastrowid


def _rows(conn, table):
    return sorted(
        (row[0], row[1], row[2] if row[2] is not None else "<NULL>")
        for row in conn.execute(f"SELECT evidence_id, run_id, discovered_by FROM {table}")
    )


def _nullable(conn, table):
    return not [row for row in conn.execute(f"PRAGMA table_info({table})") if row[1] == "discovered_by"][0][3]


def _fill(conn, table):
    """Rows of the run, of another run and of another evidence; returns the
    number of rows of the run that belong to other extractors."""
    others = [value for value in OTHERS if value is not None or _nullable(conn, table)]
    for discovered_by in OWN + others:
        _add(conn, table, 1, "run_a", discovered_by)
    _add(conn, table, 1, "run_b", OWN[0])  # another run
    _add(conn, table, 2, "run_a", OWN[0])  # another evidence
    return len(others)


@pytest.mark.parametrize("helper,table", HELPERS, ids=[t for _, t in HELPERS])
class TestDiscoveredBy:
    def test_without_discovered_by_the_whole_run_is_deleted(self, conn, helper, table):
        others = _fill(conn, table)

        deleted = helper(conn, 1, "run_a")

        assert deleted == len(OWN) + others
        assert _rows(conn, table) == [(1, "run_b", OWN[0]), (2, "run_a", OWN[0])]

    def test_only_the_named_extractor_is_deleted(self, conn, helper, table):
        _fill(conn, table)
        before = _rows(conn, table)

        deleted = helper(conn, 1, "run_a", discovered_by=["ie_history"])

        assert deleted == len(OWN)
        removed = [(1, "run_a", value) for value in OWN]
        assert _rows(conn, table) == sorted(row for row in before if row not in removed)

    def test_several_names(self, conn, helper, table):
        _fill(conn, table)

        deleted = helper(conn, 1, "run_a", discovered_by=("ie_history", "ie_cache_metadata", "ie_history"))

        assert deleted == len(OWN) + 1

    def test_empty_names_delete_nothing(self, conn, helper, table):
        _fill(conn, table)
        before = _rows(conn, table)

        assert helper(conn, 1, "run_a", discovered_by=[]) == 0
        assert _rows(conn, table) == before

    def test_names_are_not_patterns(self, conn, helper, table):
        """% and _ are plain characters, also the LIKE escape character."""
        for value in ("a_c:1", "abc:1", "a%:1", "axyz:1", "a\\_c:1", "a\\bc:1"):
            _add(conn, table, 1, "run_a", value)

        assert helper(conn, 1, "run_a", discovered_by=["a_c"]) == 1
        assert helper(conn, 1, "run_a", discovered_by=["a%"]) == 1
        assert helper(conn, 1, "run_a", discovered_by=["a\\_c"]) == 1
        assert sorted(row[2] for row in _rows(conn, table)) == ["a\\bc:1", "abc:1", "axyz:1"]


def test_delete_sessions_by_run_passes_discovered_by(conn):
    others = {table: _fill(conn, table) for table in SESSION_TABLES}

    deleted = delete_sessions_by_run(conn, 1, "run_a", discovered_by=["ie_history"])

    assert deleted == len(OWN) * len(SESSION_TABLES)
    for table in SESSION_TABLES:
        assert len(_rows(conn, table)) == others[table] + 2


def test_delete_by_run_with_discovered_by_commits(conn):
    _fill(conn, "urls")

    delete_by_run(conn, TABLE_SCHEMAS["urls"], 1, "run_a", discovered_by=["ie_history"])

    assert not conn.in_transaction


def test_table_without_discovered_by_is_refused(conn):
    with pytest.raises(ValueError, match="no discovered_by column"):
        delete_by_run(conn, TABLE_SCHEMAS["session_storage"], 1, "run_a", discovered_by=["x"])


def test_condition_is_parameterised():
    sql, params = discovered_by_condition(["a'b", "c"])

    assert "a'b" not in sql
    assert params == ["a'b", "a'b:", "a'b:", "c", "c:", "c:"]


def test_condition_needs_a_name():
    with pytest.raises(ValueError):
        discovered_by_condition([])
