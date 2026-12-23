"""Chromium and Firefox Sync Data replace the rows of a run in one transaction (issues #134, #155).

An ingestion runs inside the ingestion frame: the frame deletes the rows of
an earlier ingestion of the extractor, the extractor writes its own, and all
of it is one transaction:

- a failed delete or insert rolls everything back, the earlier rows stay,
  the result is ``error``, and the frame ends the statistics as rolled back;
- a cancel writes nothing, the earlier rows stay, and the run ends with
  ``cancelled`` and 0 records;
- a successful ingestion replaces the earlier rows; its counts are the rows
  written.

Values from the evidence are made storable while the files are parsed, so
that one file cannot make the transaction of all files fail.
"""
from __future__ import annotations

import json
import sqlite3
from dataclasses import dataclass
from typing import Dict, List
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from extractors.browser.chromium.sync_data import extractor as chromium_module
from extractors.browser.chromium.sync_data import ChromiumSyncDataExtractor
from extractors.browser.firefox.sync_data import extractor as firefox_module
from extractors.browser.firefox.sync_data import FirefoxSyncDataExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

LOCKED = "database is locked"

CHROME = "Users/{user}/AppData/Local/Google/Chrome/User Data/Default/Preferences"
FIREFOX = "Users/{user}/AppData/Roaming/Mozilla/Firefox/Profiles/{user}.default-release/signedInUser.json"


def chrome_preferences(user: str) -> bytes:
    """One account and one device; the unknown key gives a schema warning."""
    return json.dumps({
        "account_info": [{
            "account_id": f"id-{user}",
            "email": f"{user}@example.com",
            "gaia": f"gaia-{user}",
            "unknown_account_key": 1,
        }],
        "sync": {"devices": {f"device-{user}": {"name": f"PC of {user}", "type": "desktop"}}},
    }).encode()


def firefox_signed_in_user(user: str) -> bytes:
    """One account and one device; the unknown key gives a schema warning."""
    return json.dumps({
        "version": 1,
        "unknown_root_key": 1,
        "accountData": {
            "email": f"{user}@example.com",
            "uid": f"uid-{user}",
            "device": {"id": f"device-{user}", "name": f"Firefox of {user}", "type": "desktop"},
        },
    }).encode()


@dataclass
class Case:
    name: str
    extractor_class: type
    module: object
    path: str
    content: object
    browser: str


CASES = [
    Case("chromium", ChromiumSyncDataExtractor, chromium_module, CHROME, chrome_preferences, "chrome"),
    Case("firefox", FirefoxSyncDataExtractor, firefox_module, FIREFOX, firefox_signed_in_user, "firefox"),
]

# Rows of the run, compared before and after an ingestion
TABLES = {
    "sync_data": "SELECT * FROM sync_data WHERE run_id = ? ORDER BY id",
    "synced_devices": "SELECT * FROM synced_devices WHERE run_id = ? ORDER BY id",
    "browser_cache_inventory": "SELECT * FROM browser_cache_inventory WHERE run_id = ? ORDER BY id",
    "extraction_warnings": "SELECT * FROM extraction_warnings WHERE run_id = ? ORDER BY id",
}


@pytest.fixture(params=CASES, ids=lambda case: case.name)
def case(request) -> Case:
    return request.param


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


def extract(case, contents: Dict[str, bytes], tmp_path, evidence_db, case_context):
    """Extract one file per user; returns the output folder and the run id."""
    root = tmp_path / "partition1"
    root.mkdir()
    for user, content in contents.items():
        rel_path = case.path.format(user=user)
        write_file(root, rel_path, content)
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{rel_path}", 1)
    output_dir = tmp_path / "output"
    ok = case.extractor_class().run_extraction(
        PartitionFS(root, 1, EWF_PATHS),
        output_dir,
        {
            "evidence_conn": evidence_db,
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
        },
        mock_callbacks(),
    )
    assert ok is True
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert len(manifest["files"]) == len(contents)
    return output_dir, manifest["run_id"]


@pytest.fixture
def extracted(case, tmp_path, evidence_db, case_context, collector):
    """The files of two users, extracted; returns the output folder and the run id."""
    result = extract(
        case, {user: case.content(user) for user in ("alice", "bob")},
        tmp_path, evidence_db, case_context,
    )
    collector.reset_mock()
    return result


def ingest(case, output_dir, conn, case_context, callbacks=None):
    return case.extractor_class().run_ingestion(
        output_dir,
        conn,
        case_context.evidence_id,
        {"evidence_label": case_context.evidence_label},
        callbacks or mock_callbacks(),
    )


def run_rows(conn, run_id: str) -> Dict[str, List[tuple]]:
    """Every row of the run in the tables an ingestion writes."""
    return {
        table: [tuple(row) for row in conn.execute(sql, (run_id,))]
        for table, sql in TABLES.items()
    }


def assert_rolled_back(collector, case, case_context) -> None:
    """The ingestion frame ended the statistics of a failed ingestion: nothing kept."""
    collector.end_ingestion.assert_called_once_with(
        case_context.evidence_id, case.extractor_class().metadata.name, "error", rolled_back=True
    )


def sync_error(callbacks):
    """The details of the error the extractor reported for the failed write."""
    titles = [call.args[0] for call in callbacks.on_error.call_args_list]
    assert titles.count("Sync data ingestion failed") == 1, titles
    return callbacks.on_error.call_args_list[titles.index("Sync data ingestion failed")].args[1]


def assert_ingested(collector, case, records: int, accounts: int, status: str) -> None:
    """One report of the rows written and one end of the run, with this status."""
    collector.report_ingested.assert_called_once()
    assert collector.report_ingested.call_args.args[1] == case.extractor_class().metadata.name
    assert collector.report_ingested.call_args.kwargs == {"records": records, "accounts": accounts}
    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.kwargs == {"status": status}


def fail_on_insert_into(conn, table: str) -> None:
    """Make SQLite itself reject the next insert into ``table`` of this connection."""
    conn.execute(
        f"CREATE TEMP TRIGGER fail_{table} BEFORE INSERT ON main.{table} "
        "BEGIN SELECT RAISE(ABORT, 'insert rejected by test'); END"
    )


def fail_on_delete_from(conn, table: str) -> None:
    """Make SQLite itself reject the next delete from ``table`` of this connection."""
    conn.execute(
        f"CREATE TEMP TRIGGER fail_delete_{table} BEFORE DELETE ON main.{table} "
        "BEGIN SELECT RAISE(ABORT, 'delete rejected by test'); END"
    )


class ConnectionProxy:
    """The evidence connection with some methods replaced."""

    def __init__(self, conn: sqlite3.Connection, **replaced):
        self._conn = conn
        self._replaced = replaced

    def __getattr__(self, name):
        if name in self._replaced:
            return self._replaced[name]
        return getattr(self._conn, name)


def raising(error: Exception):
    def method(*args, **kwargs):
        raise error
    return method


def counts(case, accounts: int, devices: int, failed_files: int = 0) -> Dict[str, int]:
    """What the ingestion returns. The Firefox extractor does not count the
    files it could not read yet (#233, step 3)."""
    failed = {"failed_files": failed_files} if case.name == "chromium" else {}
    return {"accounts": accounts, "devices": devices, **failed}


def rewrite_manifest(output_dir, change) -> None:
    path = output_dir / "manifest.json"
    manifest = json.loads(path.read_text())
    change(manifest)
    path.write_text(json.dumps(manifest))


KEPT = "the rows of an earlier ingestion of this run, if there are any, are kept"


def test_first_ingestion_writes_the_rows(case, extracted, evidence_db, case_context, collector):
    output_dir, run_id = extracted

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.counts == counts(case, 2, 2)
    rows = run_rows(evidence_db, run_id)
    assert len(rows["sync_data"]) == 2
    assert len(rows["synced_devices"]) == 2
    statuses = [
        row[0] for row in evidence_db.execute(
            "SELECT ingestion_status FROM browser_cache_inventory WHERE run_id = ?", (run_id,)
        )
    ]
    assert statuses == ["ok", "ok"]
    assert rows["extraction_warnings"], "the unknown key of each file gives a schema warning"
    assert_ingested(collector, case, records=4, accounts=2, status="success")


def test_ingestion_again_replaces_the_rows_of_the_run(
    case, extracted, evidence_db, case_context, collector
):
    """Not doubled; the counts are the rows written."""
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    first = run_rows(evidence_db, run_id)
    collector.reset_mock()

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.counts == counts(case, 2, 2)
    again = run_rows(evidence_db, run_id)
    for table in TABLES:
        assert len(again[table]) == len(first[table]), table
    assert_ingested(collector, case, records=4, accounts=2, status="success")


@pytest.mark.parametrize(
    "failing_table", ["browser_cache_inventory", "sync_data", "synced_devices", "extraction_warnings"]
)
def test_failed_insert_keeps_the_rows_of_the_earlier_ingestion(
    case, failing_table, extracted, evidence_db, case_context, collector
):
    """SQLite rejects an insert: also the rows written before it are rolled back.

    The inventory rows are written first, then the accounts, the devices
    and the warnings: with ``extraction_warnings`` all other rows of the run
    are written before the error.
    """
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    before = run_rows(evidence_db, run_id)
    collector.reset_mock()
    fail_on_insert_into(evidence_db, failing_table)
    callbacks = mock_callbacks()

    result = ingest(case, output_dir, evidence_db, case_context, callbacks)

    assert result.status == "error"
    assert "insert rejected by test" in result.error
    assert not evidence_db.in_transaction
    assert run_rows(evidence_db, run_id) == before
    assert_rolled_back(collector, case, case_context)
    details = sync_error(callbacks)
    assert KEPT in details
    assert "insert rejected by test" in details
    # Also as an error line of the run log: Run All records only on_log
    callbacks.on_log.assert_any_call(f"Sync data ingestion failed: {details}", "error")


@pytest.mark.parametrize("failing_table", ["browser_cache_inventory", "sync_data", "extraction_warnings"])
def test_failed_delete_keeps_the_rows_of_the_earlier_ingestion(
    case, failing_table, extracted, evidence_db, case_context, collector
):
    """The frame deletes the earlier rows in the transaction too: inventory, accounts, warnings."""
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    before = run_rows(evidence_db, run_id)
    collector.reset_mock()
    fail_on_delete_from(evidence_db, failing_table)

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.status == "error"
    assert "delete rejected by test" in result.error
    assert not evidence_db.in_transaction
    assert run_rows(evidence_db, run_id) == before
    assert_rolled_back(collector, case, case_context)


def test_failed_commit_keeps_the_rows_of_the_earlier_ingestion(
    case, extracted, evidence_db, case_context, collector, monkeypatch
):
    """The one commit of the ingestion fails (a full disk). Inside the
    ingestion the commits of the extractor only close units of the
    connection, so the commit that can fail is the one at its end."""
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    before = run_rows(evidence_db, run_id)
    collector.reset_mock()
    assert not evidence_db.in_transaction
    with monkeypatch.context() as patch:
        patch.setattr(evidence_db, "_raw_commit", raising(sqlite3.OperationalError("commit rejected by test")))
        result = ingest(case, output_dir, evidence_db, case_context)

    assert result.status == "error"
    assert "commit rejected by test" in result.error
    assert not evidence_db.in_transaction
    assert run_rows(evidence_db, run_id) == before
    assert_rolled_back(collector, case, case_context)


def test_write_lock_held_by_another_connection_deletes_nothing(
    case, extracted, evidence_db, case_context, collector
):
    """``BEGIN IMMEDIATE`` of the frame waits for the busy timeout, then the ingestion fails before any delete."""
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    before = run_rows(evidence_db, run_id)
    collector.reset_mock()
    db_file = evidence_db.execute("PRAGMA database_list").fetchone()[2]
    busy_timeout = evidence_db.execute("PRAGMA busy_timeout").fetchone()[0]
    other = sqlite3.connect(db_file, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")
    evidence_db.execute("PRAGMA busy_timeout = 50")
    try:
        result = ingest(case, output_dir, evidence_db, case_context)
    finally:
        other.rollback()
        other.close()
        evidence_db.execute(f"PRAGMA busy_timeout = {busy_timeout}")

    assert result.status == "error"
    assert LOCKED in result.error
    assert not evidence_db.in_transaction
    assert run_rows(evidence_db, run_id) == before
    assert_rolled_back(collector, case, case_context)


@pytest.mark.parametrize("failing_callback", ["on_log", "on_error"])
def test_failing_callback_still_finishes_the_statistics(
    case, failing_callback, extracted, evidence_db, case_context, collector
):
    """A callback that fails while the error is reported: the frame still rolls back
    and ends the statistics."""
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    before = run_rows(evidence_db, run_id)
    collector.reset_mock()
    fail_on_insert_into(evidence_db, "sync_data")
    callbacks = mock_callbacks()

    def fail_on_the_error_report(*args):
        if failing_callback == "on_error" or args[1:] == ("error",):
            raise RuntimeError("callback failed")

    getattr(callbacks, failing_callback).side_effect = fail_on_the_error_report

    result = ingest(case, output_dir, evidence_db, case_context, callbacks)

    assert result.status == "error"
    assert run_rows(evidence_db, run_id) == before
    assert_rolled_back(collector, case, case_context)


def test_error_text_is_escaped_in_the_messages(case, extracted, evidence_db, case_context, monkeypatch):
    output_dir, _ = extracted
    monkeypatch.setattr(
        case.module, "insert_sync_datas",
        Mock(side_effect=sqlite3.OperationalError("locked\n<b>forged</b>")),
    )
    callbacks = mock_callbacks()

    result = ingest(case, output_dir, evidence_db, case_context, callbacks)

    assert result.status == "error"
    details = sync_error(callbacks)
    assert details.endswith("locked\\n\\x3cb\\x3eforged\\x3c/b\\x3e")
    callbacks.on_log.assert_any_call(f"Sync data ingestion failed: {details}", "error")


def test_locked_database_keeps_the_rows_of_the_earlier_ingestion(
    case, extracted, evidence_db, case_context, collector, monkeypatch
):
    """The case of the issue: the account insert fails with "database is locked"."""
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    before = run_rows(evidence_db, run_id)
    collector.reset_mock()
    monkeypatch.setattr(
        case.module, "insert_sync_datas", Mock(side_effect=sqlite3.OperationalError(LOCKED))
    )

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.status == "error"
    assert LOCKED in result.error
    assert run_rows(evidence_db, run_id) == before
    assert_rolled_back(collector, case, case_context)


def test_failed_first_ingestion_writes_nothing(case, extracted, evidence_db, case_context, collector):
    output_dir, run_id = extracted
    fail_on_insert_into(evidence_db, "synced_devices")

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.status == "error"
    assert run_rows(evidence_db, run_id) == {table: [] for table in TABLES}
    assert_rolled_back(collector, case, case_context)


@pytest.mark.parametrize("cancel_after_checks", [0, 1], ids=["before the first file", "after the first file"])
def test_cancelled_ingestion_keeps_the_rows_of_the_earlier_ingestion(
    case, cancel_after_checks, extracted, evidence_db, case_context, collector
):
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    before = run_rows(evidence_db, run_id)
    collector.reset_mock()
    callbacks = mock_callbacks()
    checks = iter([False] * cancel_after_checks + [True] * 10)
    callbacks.is_cancelled.side_effect = lambda: next(checks)

    result = ingest(case, output_dir, evidence_db, case_context, callbacks)

    assert result.counts == {"accounts": 0, "devices": 0}
    assert run_rows(evidence_db, run_id) == before
    assert_ingested(collector, case, records=0, accounts=0, status="cancelled")
    callbacks.on_log.assert_any_call(f"Ingestion cancelled: nothing was written; {KEPT}", "warning")


def test_no_files_to_ingest_removes_the_rows_of_the_run(
    case, extracted, evidence_db, case_context, collector
):
    """The manifest of the run lists no file now: the run has no rows."""
    output_dir, run_id = extracted
    ingest(case, output_dir, evidence_db, case_context)
    collector.reset_mock()
    rewrite_manifest(output_dir, lambda manifest: manifest.update(files=[]))

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.counts == counts(case, 0, 0)
    assert run_rows(evidence_db, run_id) == {table: [] for table in TABLES}
    assert_ingested(collector, case, records=0, accounts=0, status="success")


def test_unreadable_manifest_entry_does_not_change_the_inventory_row_of_the_file_before(
    case, extracted, evidence_db, case_context, collector
):
    """An entry without a path fails before its inventory row is built."""
    output_dir, run_id = extracted

    def insert_entry_without_path(manifest):
        manifest["files"].insert(1, {**manifest["files"][0], "extracted_path": None})

    rewrite_manifest(output_dir, insert_entry_without_path)

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.counts == counts(case, 2, 2, failed_files=1)
    statuses = [
        row[0] for row in evidence_db.execute(
            "SELECT ingestion_status FROM browser_cache_inventory WHERE run_id = ? ORDER BY id",
            (run_id,),
        )
    ]
    assert statuses == ["ok", "ok"]
    assert_ingested(collector, case, records=4, accounts=2, status="partial" if case.name == "chromium" else "success")


def test_statistics_on_the_same_connection_do_not_commit_the_transaction(
    case, extracted, evidence_db, case_context, monkeypatch
):
    """The real collector writes through the cached connection of the ingestion.

    ``DatabaseManager.get_evidence_conn`` returns the same connection on one
    thread, and the statistics helper commits it. If statistics were written
    inside the transaction, the delete of the earlier rows would be committed
    before the failed insert.
    """
    output_dir, run_id = extracted
    manager = case_context.manager
    assert manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label) is evidence_db
    monkeypatch.setattr(StatisticsCollector, "_instance", None)
    monkeypatch.setattr(StatisticsCollector, "_initialized", False)
    StatisticsCollector.install(manager)
    try:
        ingest(case, output_dir, evidence_db, case_context)
        before = run_rows(evidence_db, run_id)
        fail_on_insert_into(evidence_db, "synced_devices")

        result = ingest(case, output_dir, evidence_db, case_context)

        assert result.status == "error"
        assert run_rows(evidence_db, run_id) == before
        status = evidence_db.execute(
            "SELECT status FROM extractor_statistics WHERE evidence_id = ? AND extractor_name = ?",
            (case_context.evidence_id, case.extractor_class().metadata.name),
        ).fetchone()[0]
        # Ended by the ingestion frame after its rollback
        assert status == "error"
    finally:
        StatisticsCollector.reset()


def test_open_transaction_on_the_connection_is_committed_first(
    case, extracted, evidence_db, case_context, collector
):
    """A write left open on the connection is not rolled back with the ingestion."""
    output_dir, _ = extracted
    evidence_db.execute("CREATE TABLE IF NOT EXISTS test_marker (value TEXT)")
    evidence_db.commit()
    evidence_db.execute("INSERT INTO test_marker VALUES ('before the ingestion')")
    assert evidence_db.in_transaction
    fail_on_insert_into(evidence_db, "synced_devices")

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.status == "error"
    values = [row[0] for row in evidence_db.execute("SELECT value FROM test_marker")]
    assert values == ["before the ingestion"]


# A 30-digit integer: more than SQLite stores as an integer
BIG = 123456789012345678901234567890


def chrome_crafted(email) -> bytes:
    """Lone surrogates in an unknown key and in the email; an integer as account id."""
    return json.dumps({
        "account_info": [{"account_id": BIG, "email": email, "k\ud800": 1}],
    }).encode()


def firefox_crafted(email) -> bytes:
    return json.dumps({
        "version": 1,
        "k\ud800": 1,
        "accountData": {"email": email, "uid": BIG},
    }).encode()


CRAFTED = {"chromium": (chrome_crafted, "account_info.k\\ud800"), "firefox": (firefox_crafted, "root.k\\ud800")}


@pytest.mark.parametrize(
    "email, stored_email",
    [("evil\ud800", "evil\\ud800"), ({"a": 1}, '{"a": 1}')],
    ids=["surrogate", "dict"],
)
def test_values_sqlite_cannot_store_do_not_cost_the_rows_of_the_other_files(
    case, email, stored_email, tmp_path, evidence_db, case_context, collector
):
    """Every file of the run is written. Such values are stored as text; the
    Chromium extractor leaves out and reports one that is of another type
    than the browser writes (#233)."""
    crafted, warning_item = CRAFTED[case.name]
    output_dir, run_id = extract(
        case, {"alice": case.content("alice"), "mallory": crafted(email)},
        tmp_path, evidence_db, case_context,
    )
    collector.reset_mock()

    result = ingest(case, output_dir, evidence_db, case_context)

    assert result.counts["accounts"] == 2
    accounts = {
        row[0]: (row[1], row[2]) for row in evidence_db.execute(
            "SELECT source_path, email, account_id FROM sync_data WHERE run_id = ?", (run_id,)
        )
    }
    assert len(accounts) == 2
    alice = next(path for path in accounts if "alice" in path)
    mallory = next(path for path in accounts if "mallory" in path)
    assert accounts[alice][0] == "alice@example.com"
    chromium = case.name == "chromium"
    if chromium:
        assert accounts[mallory] == (stored_email if isinstance(email, str) else None, None)
    else:
        assert accounts[mallory] == (stored_email, str(BIG))
    statuses = [
        row[0] for row in evidence_db.execute(
            "SELECT ingestion_status FROM browser_cache_inventory WHERE run_id = ? ORDER BY ingestion_status",
            (run_id,),
        )
    ]
    assert statuses == (["ok", "partial"] if chromium else ["ok", "ok"])
    warnings = [
        row[0] for row in evidence_db.execute(
            "SELECT item_name FROM extraction_warnings WHERE run_id = ?", (run_id,)
        )
    ]
    assert warning_item in warnings
    collector.finish_run.assert_called_once()
    assert collector.finish_run.call_args.kwargs == {"status": "partial" if chromium else "success"}
