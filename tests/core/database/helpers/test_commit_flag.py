"""The ``commit`` keyword of the helpers that a run writes in one transaction (issue #134).

By default every helper commits at once, as before. With ``commit=False`` the
write stays in the caller's open transaction: it is neither committed nor
rolled back by the helper, so a rollback of the caller undoes it.
"""
from __future__ import annotations

import pytest

from core.database import (
    delete_browser_inventory_by_run,
    insert_browser_inventory,
    update_inventory_ingestion_status,
)
from core.database.helpers.extraction_warnings import (
    delete_extraction_warnings_by_run,
    insert_extraction_warnings,
)
from core.database.helpers.sync_data import (
    delete_sync_data_by_run,
    delete_synced_devices_by_run,
    insert_sync_datas,
    insert_synced_devices,
)
from extractors._shared.extraction_warnings import ExtractionWarningCollector

RUN_ID = "run-1"


@pytest.fixture
def evidence_id(case_context):
    return case_context.evidence_id


def count(conn, table: str) -> int:
    return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def account(email: str) -> dict:
    return {"browser": "chrome", "email": email, "source_path": "/Preferences", "run_id": RUN_ID}


def device(device_id: str) -> dict:
    return {
        "browser": "chrome", "device_id": device_id, "device_name": device_id,
        "source_path": "/Preferences", "run_id": RUN_ID,
    }


def add_inventory(conn, evidence_id: int, **kwargs) -> int:
    return insert_browser_inventory(
        conn,
        evidence_id=evidence_id,
        browser="chrome",
        artifact_type="sync_data",
        run_id=RUN_ID,
        extracted_path="out/Preferences",
        extraction_status="ok",
        extraction_timestamp_utc="2026-12-04T00:00:00+00:00",
        logical_path="/Users/a/Preferences",
        **kwargs,
    )


def warning(item: str) -> dict:
    return {
        "run_id": RUN_ID,
        "extractor_name": "chromium_sync_data",
        "warning_type": "unknown_json_key",
        "item_name": item,
    }


INSERTS = {
    "insert_sync_datas": ("sync_data", lambda conn, eid, **kw: insert_sync_datas(conn, eid, [account("a@example.com")], **kw)),
    "insert_synced_devices": ("synced_devices", lambda conn, eid, **kw: insert_synced_devices(conn, eid, [device("d1")], **kw)),
    "insert_browser_inventory": ("browser_cache_inventory", lambda conn, eid, **kw: add_inventory(conn, eid, **kw)),
    "insert_extraction_warnings": ("extraction_warnings", lambda conn, eid, **kw: insert_extraction_warnings(conn, eid, [warning("k")], **kw)),
}


def flush_one_warning(conn, evidence_id, **kwargs) -> int:
    collector = ExtractionWarningCollector("chromium_sync_data", RUN_ID, evidence_id)
    collector.add_warning(warning_type="unknown_json_key", item_name="k")
    return collector.flush_to_database(conn, **kwargs)


INSERTS["flush_to_database"] = ("extraction_warnings", flush_one_warning)


@pytest.mark.parametrize("name", sorted(INSERTS))
def test_insert_commits_by_default(name, evidence_db, evidence_id):
    table, write = INSERTS[name]

    write(evidence_db, evidence_id)
    evidence_db.rollback()

    assert count(evidence_db, table) == 1


@pytest.mark.parametrize("name", sorted(INSERTS))
def test_insert_without_commit_is_undone_by_a_rollback(name, evidence_db, evidence_id):
    table, write = INSERTS[name]

    write(evidence_db, evidence_id, commit=False)

    assert evidence_db.in_transaction
    assert count(evidence_db, table) == 1
    evidence_db.rollback()
    assert count(evidence_db, table) == 0


DELETES = {
    "delete_sync_data_by_run": ("sync_data", delete_sync_data_by_run),
    "delete_synced_devices_by_run": ("synced_devices", delete_synced_devices_by_run),
    "delete_browser_inventory_by_run": ("browser_cache_inventory", delete_browser_inventory_by_run),
    "delete_extraction_warnings_by_run": (
        "extraction_warnings",
        lambda conn, eid, run_id, **kw: delete_extraction_warnings_by_run(
            conn, eid, "chromium_sync_data", run_id, **kw
        ),
    ),
}


@pytest.fixture
def rows_of_the_run(evidence_db, evidence_id):
    insert_sync_datas(evidence_db, evidence_id, [account("a@example.com")])
    insert_synced_devices(evidence_db, evidence_id, [device("d1")])
    add_inventory(evidence_db, evidence_id)
    insert_extraction_warnings(evidence_db, evidence_id, [warning("k")])
    assert not evidence_db.in_transaction


@pytest.mark.parametrize("name", sorted(DELETES))
def test_delete_commits_by_default(name, evidence_db, evidence_id, rows_of_the_run):
    table, delete = DELETES[name]

    assert delete(evidence_db, evidence_id, RUN_ID) == 1
    evidence_db.rollback()

    assert count(evidence_db, table) == 0


@pytest.mark.parametrize("name", sorted(DELETES))
def test_delete_without_commit_is_undone_by_a_rollback(name, evidence_db, evidence_id, rows_of_the_run):
    table, delete = DELETES[name]

    assert delete(evidence_db, evidence_id, RUN_ID, commit=False) == 1

    assert evidence_db.in_transaction
    assert count(evidence_db, table) == 0
    evidence_db.rollback()
    assert count(evidence_db, table) == 1


def test_inventory_status_update_commits_by_default(evidence_db, evidence_id):
    inventory_id = add_inventory(evidence_db, evidence_id)

    update_inventory_ingestion_status(evidence_db, inventory_id=inventory_id, status="ok", records_parsed=3)
    evidence_db.rollback()

    row = evidence_db.execute(
        "SELECT ingestion_status, records_parsed FROM browser_cache_inventory WHERE id = ?", (inventory_id,)
    ).fetchone()
    assert tuple(row) == ("ok", 3)


def test_inventory_status_update_without_commit_is_undone_by_a_rollback(evidence_db, evidence_id):
    inventory_id = add_inventory(evidence_db, evidence_id)

    update_inventory_ingestion_status(
        evidence_db, inventory_id=inventory_id, status="ok", records_parsed=3, commit=False
    )

    assert evidence_db.in_transaction
    evidence_db.rollback()
    row = evidence_db.execute(
        "SELECT ingestion_status, records_parsed FROM browser_cache_inventory WHERE id = ?", (inventory_id,)
    ).fetchone()
    assert tuple(row) == ("pending", 0)


def test_batch_insert_without_commit_leaves_a_failure_to_the_caller(evidence_db, evidence_id):
    """A failing batch does not roll back the caller's earlier writes of the transaction."""
    insert_sync_datas(evidence_db, evidence_id, [account("a@example.com")], commit=False)
    evidence_db.execute(
        "CREATE TEMP TRIGGER fail_devices BEFORE INSERT ON main.synced_devices "
        "BEGIN SELECT RAISE(ABORT, 'rejected'); END"
    )

    with pytest.raises(Exception, match="rejected"):
        insert_synced_devices(evidence_db, evidence_id, [device("d1")], commit=False)

    # Still open with the earlier write: the caller decides
    assert evidence_db.in_transaction
    assert count(evidence_db, "sync_data") == 1
    evidence_db.rollback()
    assert count(evidence_db, "sync_data") == 0
