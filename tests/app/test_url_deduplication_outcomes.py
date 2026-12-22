"""What a URL deduplication leaves when it stops on an error, and after its commit (issue #211).

``CaseDataAccess.deduplicate_urls`` on a real case with the real helper: an
error before the helper's one commit is rolled back before the process log
row is written; after the commit only that row can fail, and the run is
complete.
"""
from __future__ import annotations

import json
import logging
import sqlite3
from pathlib import Path

import pytest

from app.data import CaseDataAccess, UrlDeduplicationFailed, discard_case_stats_cache
from core.database.connection import HoldingConnection
from core.database.helpers import delete_tag_associations_of_artifacts
from tests.fixtures.url_fixtures import build_url_fixture_case

_ROWS_SQL = "SELECT id, url, source_path, occurrence_count FROM urls WHERE discovered_by = 'dup' ORDER BY id"
_ROW_SQL = "SELECT exit_code, finished_at_utc, stdout, stderr FROM process_log WHERE task = 'url_deduplication'"
_COUNT_SQL = "SELECT COUNT(*) FROM urls WHERE evidence_id = ? AND discovered_by IN"


class _Case:
    def __init__(self, data: CaseDataAccess, evidence_id: int, db_file: Path) -> None:
        self.data = data
        self.evidence_id = evidence_id
        self.db_file = db_file

    def read(self, sql: str) -> list:
        """What is committed, read through a connection of its own."""
        conn = sqlite3.connect(f"file:{self.db_file}?mode=ro", uri=True)
        try:
            return conn.execute(sql).fetchall()
        finally:
            conn.close()

    def write(self, sql: str) -> None:
        conn = sqlite3.connect(self.db_file)
        try:
            with conn:
                conn.execute(sql)
        finally:
            conn.close()

    def deduplicate(self):
        return self.data.deduplicate_urls(self.evidence_id, ["dup"])

    def rollback_open_transaction(self) -> None:
        with self.data._use_evidence_conn(self.evidence_id):
            self.data._connect().rollback()


@pytest.fixture
def case(tmp_path: Path):
    """An evidence with the groups a, b and c of two duplicates each; the rows of b count 2 and 3."""
    fixture = build_url_fixture_case(tmp_path / "case", rows_per_evidence=0)
    evidence_id = fixture.evidence_ids[0]
    data = CaseDataAccess(fixture.case_folder, fixture.case_db_path)
    db_file = data.db_manager.evidence_db_path(evidence_id, fixture.labels[evidence_id], create_dirs=False)
    conn = sqlite3.connect(db_file)
    try:
        with conn:
            conn.executemany(
                "INSERT INTO urls(evidence_id, url, domain, discovered_by, source_path, occurrence_count) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (evidence_id, f"https://example.com/{name}", "example.com", "dup", f"/{name}/{copy}", count)
                    for name, counts in (("a", (1, 1)), ("b", (2, 3)), ("c", (1, 1)))
                    for copy, count in enumerate(counts)
                ],
            )
    finally:
        conn.close()
    yield _Case(data, evidence_id, db_file)
    data.close()
    discard_case_stats_cache(fixture.case_db_path)


def _fail_in_the_second_group(case: _Case, monkeypatch) -> str:
    # A real SQLite error in group b, after the row it keeps was updated
    case.write(
        "CREATE TRIGGER fail_in_b BEFORE DELETE ON urls WHEN OLD.url = 'https://example.com/b' "
        "BEGIN SELECT RAISE(ABORT, 'failure in group b'); END"
    )
    return "failure in group b"


def _fail_in_the_rebuild_of_the_indexes(case: _Case, monkeypatch) -> str:
    case.write("DROP INDEX idx_urls_domain")
    return "unable to identify the object to be reindexed"


def _fail_in_the_final_count(case: _Case, monkeypatch) -> str:
    counts = []

    def execute(self, sql, *args):
        if sql.startswith(_COUNT_SQL):
            counts.append(sql)
            if len(counts) == 2:
                raise sqlite3.OperationalError("disk I/O error")
        return sqlite3.Connection.execute(self, sql, *args)

    monkeypatch.setattr(HoldingConnection, "execute", execute, raising=False)
    return "disk I/O error"


_FAILURES = {
    "second_group": _fail_in_the_second_group,
    "rebuild_of_the_indexes": _fail_in_the_rebuild_of_the_indexes,
    "final_count": _fail_in_the_final_count,
}


@pytest.mark.parametrize("where", sorted(_FAILURES))
def test_an_error_before_the_commit_leaves_every_url_as_before(case, monkeypatch, where):
    before = case.read(_ROWS_SQL)
    error = _FAILURES[where](case, monkeypatch)

    with pytest.raises(UrlDeduplicationFailed) as raised:
        case.deduplicate()

    assert raised.value.urls_unchanged
    assert raised.value.rollback_error is None
    assert raised.value.error == error
    assert str(raised.value) == error
    # Among them occurrence_count of the row group b keeps
    assert case.read(_ROWS_SQL) == before
    exit_code, finished, stdout, stderr = case.read(_ROW_SQL)[0]
    assert (exit_code, stdout, stderr) == (1, None, f"{error}; no URL was changed")
    assert finished is not None


def _rollback_that_raises(monkeypatch, *, rolls_back: bool) -> list:
    """Every rollback of a connection raises; with ``rolls_back`` after it has rolled back."""
    calls = []

    def rollback(self):
        calls.append(True)
        if rolls_back:
            sqlite3.Connection.rollback(self)
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(HoldingConnection, "rollback", rollback)
    return calls


def test_a_rollback_that_raises_after_the_transaction_ended_says_it_is_not_known(case, monkeypatch):
    before = case.read(_ROWS_SQL)
    _fail_in_the_second_group(case, monkeypatch)
    calls = _rollback_that_raises(monkeypatch, rolls_back=True)

    with pytest.raises(UrlDeduplicationFailed) as raised:
        case.deduplicate()

    assert calls  # the run was rolled back through the patched method
    assert not raised.value.urls_unchanged
    assert raised.value.rollback_error == "disk I/O error"
    assert raised.value.error == "failure in group b"
    exit_code, finished, stdout, stderr = case.read(_ROW_SQL)[0]
    assert (exit_code, stdout) == (1, None)
    assert stderr == (
        "failure in group b; the rollback failed: disk I/O error; it is not known whether URLs were changed"
    )
    assert "no URL was changed" not in stderr
    assert finished is not None
    assert case.read(_ROWS_SQL) == before


def _warnings(caplog) -> list:
    return [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]


def test_a_rollback_that_raises_with_the_transaction_open_closes_the_connection(case, monkeypatch, caplog):
    """Finishing the row would commit what the run changed: the row stays unfinished, and the
    connection, which stays in the cache of the thread, is closed, which drops the open changes."""
    before = case.read(_ROWS_SQL)
    _fail_in_the_second_group(case, monkeypatch)
    _rollback_that_raises(monkeypatch, rolls_back=False)

    with caplog.at_level(logging.WARNING), pytest.raises(UrlDeduplicationFailed) as raised:
        case.deduplicate()

    monkeypatch.undo()
    assert not raised.value.urls_unchanged
    assert raised.value.rollback_error == "disk I/O error"
    warnings = _warnings(caplog)
    assert any(
        "failed: failure in group b; its rollback failed: disk I/O error; "
        "it is not known whether URLs were changed; its process log row was not finished, "
        "since that would commit the open transaction of the run; "
        "its connection was closed, which drops the open changes" in message
        for message in warnings
    ), warnings
    assert not any("no URL was changed" in message for message in warnings), warnings
    assert case.read(_ROW_SQL) == [(None, None, None, None)]
    assert case.read(_ROWS_SQL) == before

    # Another connection can write at once: no write lock is left
    other = sqlite3.connect(case.db_file, timeout=0, isolation_level=None)
    try:
        other.execute("BEGIN IMMEDIATE")
        other.execute("DROP TRIGGER fail_in_b")
        other.execute("COMMIT")
    finally:
        other.close()

    # A later use of the connection of this thread commits nothing of the run
    with case.data._use_evidence_conn(case.evidence_id):
        with case.data._connect() as conn:
            conn.execute("UPDATE process_log SET command = command WHERE task = 'url_deduplication'")
    assert case.read(_ROWS_SQL) == before

    # A second run on the same thread starts from the URLs as they were
    result = case.deduplicate()

    assert result == {
        "total_before": 6,
        "total_after": 3,
        "duplicates_removed": 3,
        "unique_urls_affected": 3,
        "tag_associations_removed": 0,
        "process_log_error": None,
    }
    assert [(url, count) for _id, url, _paths, count in case.read(_ROWS_SQL)] == [
        ("https://example.com/a", 2),
        ("https://example.com/b", 5),
        ("https://example.com/c", 2),
    ]
    rows = case.read(_ROW_SQL)
    assert rows[0] == (None, None, None, None)
    assert rows[1][0] == 0


def test_a_connection_that_cannot_be_closed_after_a_failed_rollback_is_named_in_the_warning(
    case, monkeypatch, caplog
):
    before = case.read(_ROWS_SQL)
    _fail_in_the_second_group(case, monkeypatch)
    _rollback_that_raises(monkeypatch, rolls_back=False)

    def failing_close(self):
        raise sqlite3.OperationalError("unable to close")

    monkeypatch.setattr(HoldingConnection, "close", failing_close, raising=False)

    with caplog.at_level(logging.WARNING), pytest.raises(UrlDeduplicationFailed) as raised:
        case.deduplicate()

    monkeypatch.undo()
    try:
        assert not raised.value.urls_unchanged
        warnings = _warnings(caplog)
        assert any(
            "it is not known whether URLs were changed; its process log row was not finished, "
            "since that would commit the open transaction of the run; closing its connection "
            "failed too: unable to close, so that transaction can still be open on it" in message
            for message in warnings
        ), warnings
        assert not any("drops the open changes" in message for message in warnings), warnings
        assert case.read(_ROW_SQL) == [(None, None, None, None)]
        assert case.read(_ROWS_SQL) == before
    finally:
        case.rollback_open_transaction()


def test_an_optional_reindex_whose_error_ended_the_transaction_fails_the_run(case, monkeypatch):
    """SQLite rolls a transaction back by itself on some errors; the run is not reported as complete."""
    before = case.read(_ROWS_SQL)

    def execute(self, sql, *args):
        if sql == "REINDEX idx_urls_evidence_occurrence":
            sqlite3.Connection.rollback(self)  # as SQLite does on an I/O error
            raise sqlite3.OperationalError("disk I/O error")
        return sqlite3.Connection.execute(self, sql, *args)

    monkeypatch.setattr(HoldingConnection, "execute", execute, raising=False)

    with pytest.raises(UrlDeduplicationFailed) as raised:
        case.deduplicate()

    assert raised.value.urls_unchanged
    assert case.read(_ROWS_SQL) == before
    exit_code, _finished, stdout, stderr = case.read(_ROW_SQL)[0]
    assert (exit_code, stdout, stderr) == (1, None, "disk I/O error; no URL was changed")


def test_a_process_log_row_that_cannot_be_finished_after_the_commit_leaves_a_complete_deduplication(
    case, monkeypatch, caplog
):
    import core.database.helpers as helpers_module

    finalize = helpers_module.finalize_process_log

    def failing_finalize(conn, log_id, **kwargs):
        if kwargs["exit_code"] == 0:
            raise sqlite3.OperationalError("database is locked")
        return finalize(conn, log_id, **kwargs)

    monkeypatch.setattr(helpers_module, "finalize_process_log", failing_finalize)

    with caplog.at_level(logging.WARNING):
        result = case.deduplicate()

    assert result == {
        "total_before": 6,
        "total_after": 3,
        "duplicates_removed": 3,
        "unique_urls_affected": 3,
        "tag_associations_removed": 0,
        "process_log_error": "database is locked",
    }
    assert [(url, count) for _id, url, _paths, count in case.read(_ROWS_SQL)] == [
        ("https://example.com/a", 2),
        ("https://example.com/b", 5),
        ("https://example.com/c", 2),
    ]
    assert case.read(_ROW_SQL) == [(None, None, None, None)]
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any(
        "completed (6 URLs before, 3 after, 3 duplicates removed, 0 tags deleted with them); "
        "its process log row could not be finished: database is locked" in message
        for message in warnings
    ), warnings


def test_a_complete_deduplication_has_no_process_log_error(case):
    result = case.deduplicate()

    assert result["process_log_error"] is None
    assert result["duplicates_removed"] == 3
    assert case.read(_ROW_SQL)[0][0] == 0


# --- the process_log row of the run (issue #168) ----------------------------

_STATUS_SQL = "SELECT run_id, status, exit_code, records_ingested FROM process_log WHERE task = 'url_deduplication'"
RUN_ID = "20261211T080000_aaaaaaaa"


def test_the_row_of_a_complete_deduplication_has_its_run_id_status_and_count(case):
    case.data.deduplicate_urls(case.evidence_id, ["dup"], run_id=RUN_ID)

    assert case.read(_STATUS_SQL) == [(RUN_ID, "success", 0, 3)]


def test_the_row_of_a_cancelled_deduplication_is_cancelled(case):
    from app.data import UrlDeduplicationCancelled

    before = case.read(_ROWS_SQL)

    def cancel(current, total):  # noqa: ARG001
        raise UrlDeduplicationCancelled()

    with pytest.raises(UrlDeduplicationCancelled):
        case.data.deduplicate_urls(case.evidence_id, ["dup"], run_id=RUN_ID, progress_callback=cancel)

    assert case.read(_ROWS_SQL) == before
    assert case.read(_STATUS_SQL) == [(RUN_ID, "cancelled", 1, None)]


def test_the_row_of_a_failed_deduplication_is_an_error(case, monkeypatch):
    _fail_in_the_second_group(case, monkeypatch)

    with pytest.raises(UrlDeduplicationFailed):
        case.data.deduplicate_urls(case.evidence_id, ["dup"], run_id=RUN_ID)

    assert case.read(_STATUS_SQL) == [(RUN_ID, "error", 1, None)]


# --- tags and list matches of the removed rows (issues #230, #234) -----------


_ASSOCIATIONS_SQL = (
    "SELECT ta.id, t.name, ta.artifact_type, ta.artifact_id FROM tag_associations ta "
    "JOIN tags t ON t.id = ta.tag_id ORDER BY ta.id"
)
_USAGE_SQL = "SELECT name, usage_count FROM tags ORDER BY name"


def _ids(case, name: str) -> list:
    return [row[0] for row in case.read(f"SELECT id FROM urls WHERE url = 'https://example.com/{name}' ORDER BY id")]


def test_the_tags_and_matches_of_a_removed_row_are_deleted_with_it(case):
    kept, removed = _ids(case, "a")
    case.data.tag_artifact(case.evidence_id, "kept tag", "url", kept)
    case.data.tag_artifact(case.evidence_id, "both", "url", kept)
    # Another kind of artifact that has the id of the removed row
    case.data.tag_artifact(case.evidence_id, "both", "cookie", removed)
    stay = case.read(_ASSOCIATIONS_SQL)
    case.data.tag_artifact(case.evidence_id, "both", "url", removed)
    case.data.tag_artifact(case.evidence_id, "removed tag", "url", removed)
    case.data.tag_artifact(case.evidence_id, "removed tag", "url", _ids(case, "b")[1])
    for url_id, list_name in ((kept, "kept list"), (removed, "removed list")):
        case.write(
            "INSERT INTO url_matches(evidence_id, url_id, list_name, match_type) "
            f"VALUES ({case.evidence_id}, {url_id}, '{list_name}', 'exact')"
        )
    assert case.read(_USAGE_SQL) == [("both", 3), ("kept tag", 1), ("removed tag", 2)]

    result = case.deduplicate()

    assert _ids(case, "a") == [kept]
    # The row that stays has only its own tags and its own match
    assert sorted(tag["name"] for tag in case.data.get_artifact_tags(case.evidence_id, "url", kept)) == [
        "both", "kept tag",
    ]
    assert case.data.get_url_matches(case.evidence_id, kept) == "kept list"
    # The associations and the match of the removed rows are gone, the others are as before (#234)
    assert case.read(_ASSOCIATIONS_SQL) == stay
    assert case.read(f"SELECT COUNT(*) FROM url_matches WHERE url_id = {removed}") == [(0,)]
    # Usage Count of the Tags tab; a tag without a use stays in the list
    assert case.read(_USAGE_SQL) == [("both", 2), ("kept tag", 1), ("removed tag", 0)]
    # The number of the tags that were deleted is kept in the process log
    assert result["tag_associations_removed"] == 3
    assert json.loads(case.read(_ROW_SQL)[0][2])["tag_associations_removed"] == 3


@pytest.mark.parametrize("where", sorted(_FAILURES))
def test_an_error_leaves_the_tags_and_the_tags_column_as_before(case, monkeypatch, where):
    case.write("UPDATE urls SET tags = '{\"stream0_size\": ' || id || '}'")
    case.data.tag_artifact(case.evidence_id, "removed tag", "url", _ids(case, "a")[1])
    queries = ("SELECT id, tags FROM urls ORDER BY id", _ASSOCIATIONS_SQL, _USAGE_SQL)
    before = [case.read(sql) for sql in queries]
    _FAILURES[where](case, monkeypatch)

    with pytest.raises(UrlDeduplicationFailed):
        case.deduplicate()

    assert [case.read(sql) for sql in queries] == before


def test_the_associations_are_deleted_in_chunks_below_the_parameter_limit(case):
    with case.data._use_evidence_conn(case.evidence_id), case.data._connect() as conn:
        conn.execute(
            "INSERT INTO tags(id, evidence_id, name, name_normalized) VALUES (1, ?, 't', 't')", (case.evidence_id,)
        )
        conn.executemany(
            "INSERT INTO tag_associations(tag_id, evidence_id, artifact_type, artifact_id) VALUES (1, ?, 'url', ?)",
            [(case.evidence_id, url_id) for url_id in range(1000, 1010)],
        )
        limit = conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, 5)
        try:
            removed = delete_tag_associations_of_artifacts(conn, case.evidence_id, "url", range(999, 1009))
        finally:
            conn.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)

    assert removed == 9
    assert case.read("SELECT artifact_id FROM tag_associations") == [(1009,)]
    assert case.read(_USAGE_SQL) == [("t", 1)]
