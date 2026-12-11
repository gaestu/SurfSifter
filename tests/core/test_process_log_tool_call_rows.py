"""get_tool_call_rows returns the process_log rows of external program calls (issue #2)."""

from __future__ import annotations

import sqlite3

import pytest

from core.database.connection import migrate
from core.database.helpers import get_tool_call_rows
from core.database.helpers.process_log import insert_process_log
from core.database.manager import EVIDENCE_MIGRATIONS_DIR


@pytest.fixture
def conn():
    connection = sqlite3.connect(":memory:")
    migrate(connection, migrations_dir=EVIDENCE_MIGRATIONS_DIR)
    yield connection
    connection.close()


def _row(conn, task, extractor_name, evidence_id=1):
    return insert_process_log(conn, evidence_id, task, f"{task} args", exit_code=0,
                              extractor_name=extractor_name)


def test_only_rows_named_extractor_colon_task_of_the_evidence(conn):
    fls = _row(conn, "fls", "file_list:fls")
    icat = _row(conn, "icat", "firefox_cache:icat")
    _row(conn, "extract:file_list", "file_list")
    _row(conn, "file_list:ingest", "file_list:ingest")
    _row(conn, "swiftbeaver", "swiftbeaver:ingest_summary")
    # The SwiftBeaver call an ingestion records for output made before #126
    legacy_swiftbeaver = _row(conn, "swiftbeaver", "swiftbeaver:tool")
    _row(conn, "swiftbeaver", ":tool")
    _row(conn, "fls", "fls")
    _row(conn, "fls", ":fls")
    _row(conn, "fls", "file_list:fls", evidence_id=2)
    # A task with LIKE wildcards matches only itself
    _row(conn, "bulk_extractor", "carver:bulkXextractor")
    bulk = _row(conn, "bulk_extractor", "carver:bulk_extractor")

    rows = get_tool_call_rows(conn, 1)

    assert [row["id"] for row in rows] == [fls, icat, legacy_swiftbeaver, bulk]
    assert rows[0]["task"] == "fls"
    assert rows[0]["extractor_name"] == "file_list:fls"
    assert "warnings_json" in rows[0]


def test_no_rows(conn):
    assert get_tool_call_rows(conn, 1) == []
