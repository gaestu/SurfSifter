"""Evidence migrations 0016 and 0017 (issue #155).

0016: the 14 tables several extractors share get ``discovered_by``. Rows
written before are attributed where it is certain (their run id is recorded
for exactly one extractor, and that extractor writes the table); the others
keep NULL.

0017: ``process_log`` gets ``status``.
"""
from __future__ import annotations

import logging
import shutil
import sqlite3
from pathlib import Path

import pytest

from core.audit_logging import create_process_log_enhanced, finalize_process_log_enhanced
from core.database import EVIDENCE_MIGRATIONS_DIR, migrate
from core.database.helpers.ingestion_rows import DISCOVERED_BY_ADDED_TABLES, SHARED_TABLE_WRITERS
from core.database.manager import (
    _ensure_discovered_by_on_shared_tables,
    _ensure_process_log_status_column,
)
from core.database.schema.validator import _apply_ensure_column_functions, _baseline_connection

EVIDENCE = 1


def _migrate_before(conn: sqlite3.Connection, tmp_path: Path, version: int) -> None:
    previous = tmp_path / f"migrations_before_{version}"
    previous.mkdir()
    for path in sorted(EVIDENCE_MIGRATIONS_DIR.glob("*.sql")):
        if int(path.name.split("_", 1)[0]) < version:
            shutil.copy(path, previous / path.name)
    migrate(conn, migrations_dir=previous)


@pytest.fixture
def old_db(tmp_path) -> sqlite3.Connection:
    """An evidence database as it was before migration 0016 (all earlier columns added)."""
    conn = sqlite3.connect(tmp_path / "evidence.sqlite")
    _migrate_before(conn, tmp_path, 16)
    # the ensure helpers of the earlier migrations, without the two of this issue
    from core.database import manager

    for name in (
        "_ensure_file_list_partition_columns",
        "_ensure_cookies_origin_attributes_columns",
        "_ensure_extensions_preferences_columns",
        "_ensure_jump_list_working_directory_column",
        "_ensure_browser_history_forensic_columns",
        "_ensure_autofill_enhancement_columns",
        "_ensure_dpapi_decrypt_columns",
        "_ensure_extractor_statistics_phase_columns",
        "_ensure_extractor_statistics_extraction_counts_columns",
        "_ensure_hsts_entries_key",
        "_ensure_os_indicators_partition_column",
        "_ensure_image_discoveries_partition_key",
    ):
        getattr(manager, name)(conn)
    conn.commit()
    yield conn
    conn.close()


def _columns(conn, table) -> set:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def add_config(conn, run_id, key="homepage", evidence_id=EVIDENCE) -> int:
    return conn.execute(
        "INSERT INTO browser_config (evidence_id, run_id, browser, config_type, config_key, source_path) "
        "VALUES (?, ?, 'chrome', 'preference', ?, '/Preferences')",
        (evidence_id, run_id, key),
    ).lastrowid


def add_indicator(conn, run_id, evidence_id=EVIDENCE) -> int:
    return conn.execute(
        "INSERT INTO os_indicators (evidence_id, type, name, value, run_id) "
        "VALUES (?, 'system:os_version', 'ProductName', 'Windows 10', ?)",
        (evidence_id, run_id),
    ).lastrowid


def record_extracted_file(conn, extractor_name, run_id, evidence_id=EVIDENCE) -> None:
    conn.execute(
        "INSERT INTO extracted_files (evidence_id, extractor_name, run_id, dest_rel_path, dest_filename) "
        "VALUES (?, ?, ?, 'x/Preferences', 'Preferences')",
        (evidence_id, extractor_name, run_id),
    )


def record_warning(conn, extractor_name, run_id, evidence_id=EVIDENCE) -> None:
    conn.execute(
        "INSERT INTO extraction_warnings (evidence_id, run_id, extractor_name, warning_type, item_name) "
        "VALUES (?, ?, ?, 'unknown_key', 'x')",
        (evidence_id, run_id, extractor_name),
    )


def record_statistics(conn, extractor_name, run_id, evidence_id=EVIDENCE) -> None:
    conn.execute(
        "INSERT INTO extractor_statistics (evidence_id, extractor_name, run_id) VALUES (?, ?, ?)",
        (evidence_id, extractor_name, run_id),
    )


def discovered_by(conn, table) -> list:
    return [tuple(row) for row in conn.execute(f"SELECT run_id, discovered_by FROM {table} ORDER BY id")]


# ------------------------------------------------------------- the column
def test_the_old_schema_lacks_the_column_in_all_fourteen_tables(old_db):
    assert len(DISCOVERED_BY_ADDED_TABLES) == 14
    for table in DISCOVERED_BY_ADDED_TABLES:
        assert "discovered_by" not in _columns(old_db, table), table


def test_upgrade_adds_the_column_to_all_fourteen_tables(old_db):
    _ensure_discovered_by_on_shared_tables(old_db)

    for table in DISCOVERED_BY_ADDED_TABLES:
        info = {row[1]: row for row in old_db.execute(f"PRAGMA table_info({table})")}
        assert info["discovered_by"][2] == "TEXT", table
        assert info["discovered_by"][3] == 0, table  # nullable
    assert old_db.in_transaction is False


def test_a_fresh_database_has_the_column(evidence_db):
    for table in DISCOVERED_BY_ADDED_TABLES:
        assert "discovered_by" in _columns(evidence_db, table), table


def test_the_helper_can_run_again(old_db):
    add_config(old_db, "run-1")
    record_statistics(old_db, "chromium_config", "run-1")
    old_db.commit()
    _ensure_discovered_by_on_shared_tables(old_db)
    # written afterwards without a name: the helper must not attribute it later
    add_config(old_db, "run-1", key="later")
    old_db.commit()

    _ensure_discovered_by_on_shared_tables(old_db)

    assert discovered_by(old_db, "browser_config") == [("run-1", "chromium_config"), ("run-1", None)]


def test_the_validator_baseline_has_both_columns():
    conn = _baseline_connection()
    try:
        _apply_ensure_column_functions(conn)
        assert "discovered_by" in _columns(conn, "os_indicators")
        assert "status" in _columns(conn, "process_log")
    finally:
        conn.close()


# ------------------------------------------------- rows written before it
@pytest.mark.parametrize("record", [record_extracted_file, record_warning, record_statistics])
def test_a_row_is_attributed_when_its_run_is_recorded_for_one_extractor(old_db, record):
    add_config(old_db, "run-chromium")
    add_config(old_db, "run-firefox")
    record(old_db, "chromium_config", "run-chromium")
    record(old_db, "firefox_config", "run-firefox")
    old_db.commit()

    _ensure_discovered_by_on_shared_tables(old_db)

    assert discovered_by(old_db, "browser_config") == [
        ("run-chromium", "chromium_config"), ("run-firefox", "firefox_config"),
    ]


def test_a_run_recorded_in_several_tables_for_the_same_extractor_is_attributed(old_db):
    add_config(old_db, "run-1")
    record_extracted_file(old_db, "chromium_config", "run-1")
    record_statistics(old_db, "chromium_config", "run-1")
    record_warning(old_db, "chromium_config", "run-1")
    old_db.commit()

    _ensure_discovered_by_on_shared_tables(old_db)

    assert discovered_by(old_db, "browser_config") == [("run-1", "chromium_config")]


def test_a_run_id_shared_by_two_extractors_is_not_attributed(old_db, caplog):
    """Run All gives one run id to several extractors: whose row it is cannot be told."""
    add_indicator(old_db, "20261201_101010")
    add_indicator(old_db, "20261201_101010")
    record_statistics(old_db, "system_registry", "20261201_101010")
    record_statistics(old_db, "system_macos_plist", "20261201_101010")
    old_db.commit()

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        _ensure_discovered_by_on_shared_tables(old_db)

    assert discovered_by(old_db, "os_indicators") == [("20261201_101010", None)] * 2
    assert any(
        "os_indicators" in record.getMessage() and "2 row(s)" in record.getMessage()
        for record in caplog.records
    ), [record.getMessage() for record in caplog.records]


def test_a_run_recorded_for_an_extractor_that_does_not_write_the_table_is_not_attributed(old_db):
    """The batch id of a Run All, recorded only by an extractor of another table."""
    assert "chromium_history" not in SHARED_TABLE_WRITERS["os_indicators"]
    add_indicator(old_db, "20261201_101010")
    record_statistics(old_db, "chromium_history", "20261201_101010")
    old_db.commit()

    _ensure_discovered_by_on_shared_tables(old_db)

    assert discovered_by(old_db, "os_indicators") == [("20261201_101010", None)]


def test_a_run_nobody_recorded_is_not_attributed(old_db):
    add_config(old_db, "run-unknown")
    old_db.commit()

    _ensure_discovered_by_on_shared_tables(old_db)

    assert discovered_by(old_db, "browser_config") == [("run-unknown", None)]


def test_a_run_of_another_evidence_does_not_attribute(old_db):
    add_config(old_db, "run-1", evidence_id=EVIDENCE)
    record_statistics(old_db, "chromium_config", "run-1", evidence_id=2)
    old_db.commit()

    _ensure_discovered_by_on_shared_tables(old_db)

    assert discovered_by(old_db, "browser_config") == [("run-1", None)]


def test_no_row_is_changed_except_for_the_new_column(old_db):
    row_id = add_config(old_db, "run-1")
    record_statistics(old_db, "chromium_config", "run-1")
    old_db.commit()
    before = tuple(old_db.execute("SELECT * FROM browser_config WHERE id = ?", (row_id,)).fetchone())

    _ensure_discovered_by_on_shared_tables(old_db)

    after = dict(zip(
        [row[1] for row in old_db.execute("PRAGMA table_info(browser_config)")],
        old_db.execute("SELECT * FROM browser_config WHERE id = ?", (row_id,)).fetchone(),
    ))
    assert after.pop("discovered_by") == "chromium_config"
    assert tuple(after.values()) == before


def test_opening_an_old_database_through_the_manager_upgrades_it(case_context):
    """The helpers are in the list the manager runs for every evidence database."""
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        assert "discovered_by" in _columns(conn, "sync_data")
        assert "status" in _columns(conn, "process_log")
    finally:
        conn.close()


# -------------------------------------------------- 0017: process_log.status
def test_process_log_gets_the_status_column(old_db):
    assert "status" not in _columns(old_db, "process_log")
    log_id = create_process_log_enhanced(
        old_db, EVIDENCE, task="extract:x:ingest", command=None, run_id="run-0", extractor_name="x:ingest"
    )
    finalize_process_log_enhanced(old_db, log_id, exit_code=0, records_ingested=3)
    old_db.commit()

    _ensure_process_log_status_column(old_db)
    _ensure_process_log_status_column(old_db)  # again: nothing to do

    assert "status" in _columns(old_db, "process_log")
    # a row written before keeps NULL: only its exit code says how it ended
    assert [tuple(row) for row in old_db.execute("SELECT exit_code, status FROM process_log")] == [(0, None)]


@pytest.mark.parametrize("status", ["success", "partial", "error", "cancelled"])
def test_finalize_writes_the_status(evidence_db, status):
    log_id = create_process_log_enhanced(
        evidence_db, EVIDENCE, task="extract:x:ingest", command=None, run_id="run-1", extractor_name="x:ingest"
    )

    finalize_process_log_enhanced(
        evidence_db, log_id, exit_code=0, records_ingested=7, stderr="what is missing", status=status
    )

    assert tuple(evidence_db.execute(
        "SELECT status, records_ingested, stderr FROM process_log WHERE id = ?", (log_id,)
    ).fetchone()) == (status, 7, "what is missing")


def test_finalize_without_a_status_leaves_the_column_empty(evidence_db):
    """The steps that record no status (an extraction) write the row as before."""
    log_id = create_process_log_enhanced(
        evidence_db, EVIDENCE, task="extract:x", command=None, run_id="run-1", extractor_name="x"
    )

    finalize_process_log_enhanced(evidence_db, log_id, exit_code=0, records_extracted=4)

    assert tuple(evidence_db.execute(
        "SELECT exit_code, status, records_extracted FROM process_log WHERE id = ?", (log_id,)
    ).fetchone()) == (0, None, 4)
