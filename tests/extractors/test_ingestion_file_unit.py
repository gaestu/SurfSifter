"""The writes of one file inside an ingestion: all of them or none (issue #155).

- ``extractors._shared.file_unit.file_unit``: the helpers' commits wait for
  the end of the block; a block that raises is taken back as a whole, the
  files before it stay.
- ``record_carved_files`` / ``record_browser_files`` inside an ingestion: a
  write error is reported (the ingestion does not end as a success), outside
  an ingestion it is a warning as before.
- ``insert_image_with_discovery``: the picture and its find are one unit.
"""
from __future__ import annotations

import sqlite3
from unittest.mock import MagicMock

import pytest

from core.database import DatabaseManager
from core.database.helpers import images as image_helpers
from core.database.helpers.transactions import ingestion_transaction
from extractors._shared import extracted_files_audit
from extractors._shared.file_unit import file_unit

EVIDENCE_ID = 1


@pytest.fixture
def conn(tmp_path):
    manager = DatabaseManager(tmp_path, case_db_path=tmp_path / "case_surfsifter.sqlite")
    connection = manager.get_evidence_conn(EVIDENCE_ID, "evidence")
    yield connection
    connection.close()
    manager.close_all()


def _insert_url(connection, url: str) -> None:
    connection.execute(
        "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, ?, 'test', 'run')",
        (EVIDENCE_ID, url),
    )


def _urls(connection) -> list:
    return [row[0] for row in connection.execute("SELECT url FROM urls ORDER BY id")]


# --- file_unit -----------------------------------------------------------------


def test_a_file_that_fails_is_taken_back_and_the_files_before_it_stay(conn):
    with ingestion_transaction(conn) as transaction:
        with file_unit(transaction.conn) as unit:
            _insert_url(unit, "https://one.example/")
            unit.commit()

        with pytest.raises(RuntimeError):
            with file_unit(transaction.conn) as unit:
                _insert_url(unit, "https://two.example/a")
                unit.commit()  # a helper's commit: must not keep the row
                _insert_url(unit, "https://two.example/b")
                raise RuntimeError("the file is damaged")

        with file_unit(transaction.conn) as unit:
            _insert_url(unit, "https://three.example/")

    assert _urls(conn) == ["https://one.example/", "https://three.example/"]


def test_a_rollback_inside_the_unit_goes_back_to_its_start(conn):
    with ingestion_transaction(conn) as transaction:
        _insert_url(transaction.conn, "https://before.example/")
        with file_unit(transaction.conn) as unit:
            _insert_url(unit, "https://file.example/")
            unit.commit()
            unit.rollback()
            _insert_url(unit, "https://file.example/again")

    assert _urls(conn) == ["https://before.example/", "https://file.example/again"]


def test_a_helpers_with_block_does_not_commit_inside_the_unit(conn):
    with ingestion_transaction(conn) as transaction:
        with pytest.raises(RuntimeError):
            with file_unit(transaction.conn) as unit:
                with unit:
                    _insert_url(unit, "https://file.example/")
                raise RuntimeError("later step of the same file")

    assert _urls(conn) == []


def test_executescript_is_refused_inside_the_unit(conn):
    with ingestion_transaction(conn) as transaction:
        with pytest.raises(sqlite3.ProgrammingError, match="executescript"):
            with file_unit(transaction.conn) as unit:
                unit.executescript("DELETE FROM urls;")


def test_the_unit_stays_inside_the_ingestion_transaction(conn, tmp_path):
    """A finished unit is not in the database file before the ingestion commits."""
    other = sqlite3.connect(next(tmp_path.rglob("evidence_*.sqlite")))
    try:
        with pytest.raises(RuntimeError):
            with ingestion_transaction(conn) as transaction:
                with file_unit(transaction.conn) as unit:
                    _insert_url(unit, "https://one.example/")
                assert _urls(other) == []
                raise RuntimeError("the ingestion fails after the file")
        assert _urls(other) == []
    finally:
        other.close()


def test_outside_an_ingestion_the_unit_is_committed_when_it_ends(conn, tmp_path):
    other = sqlite3.connect(next(tmp_path.rglob("evidence_*.sqlite")))
    try:
        with file_unit(conn) as unit:
            _insert_url(unit, "https://one.example/")
        with pytest.raises(RuntimeError):
            with file_unit(conn) as unit:
                _insert_url(unit, "https://two.example/")
                raise RuntimeError("no")
        assert _urls(other) == ["https://one.example/"]
    finally:
        other.close()


# --- the list of extracted files inside an ingestion ---------------------------


CARVED = {"carved_files": [{"rel_path": "jpg/00000001.jpg", "offset": 512, "size": 10, "file_type": "jpg"}]}


def _failing_batch(*args, **kwargs):
    raise sqlite3.OperationalError("disk I/O error")


def test_a_failed_audit_write_inside_an_ingestion_is_reported(conn, monkeypatch):
    monkeypatch.setattr(extracted_files_audit, "insert_extracted_files_batch", _failing_batch)
    callbacks = MagicMock()

    with ingestion_transaction(conn) as transaction:
        _insert_url(transaction.conn, "https://kept.example/")
        transaction.conn.commit()
        count = extracted_files_audit.record_carved_files(
            transaction.conn, EVIDENCE_ID, "run", "foremost_carver", "1.0", CARVED, callbacks,
        )

    assert count == 0
    callbacks.on_error.assert_called_once()
    assert "disk I/O error" in callbacks.on_error.call_args.args[1]
    # The unit closed before it is not touched
    assert _urls(conn) == ["https://kept.example/"]


COPIED = {"files": [{"extracted_path": "History", "logical_path": "Users/a/History", "size_bytes": 10}]}


def test_a_failed_audit_write_in_an_extraction_stays_a_warning(conn, monkeypatch):
    """Browser extractors record their files in the extraction, the carvers in the ingestion."""
    monkeypatch.setattr(extracted_files_audit, "insert_extracted_files_batch", _failing_batch)
    callbacks = MagicMock()

    count = extracted_files_audit.record_browser_files(
        conn, EVIDENCE_ID, "run", "chromium_history", "1.0", COPIED, callbacks,
    )

    assert count == 0
    callbacks.on_error.assert_not_called()
    assert callbacks.on_log.call_args.kwargs["level"] == "warning"


# --- a picture and its find ----------------------------------------------------


IMAGE = {"rel_path": "carved/a.jpg", "filename": "a.jpg", "md5": "0" * 32, "sha256": "a" * 64}
FIND = {"discovered_by": "foremost_carver", "run_id": "run", "carved_offset_bytes": 512}


def test_a_find_that_cannot_be_written_is_raised(conn, monkeypatch):
    def failing_find(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(image_helpers, "insert_image_discovery", failing_find)

    with pytest.raises(sqlite3.OperationalError):
        image_helpers.insert_image_with_discovery(conn, EVIDENCE_ID, dict(IMAGE), dict(FIND))


def test_a_picture_whose_find_fails_is_taken_back_with_it(conn, monkeypatch):
    """The picture is not committed before its find: a rollback takes both."""
    def failing_find(*args, **kwargs):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(image_helpers, "insert_image_discovery", failing_find)

    with ingestion_transaction(conn) as transaction:
        with pytest.raises(sqlite3.OperationalError):
            with file_unit(transaction.conn) as unit:
                image_helpers.insert_image_with_discovery(unit, EVIDENCE_ID, dict(IMAGE), dict(FIND))

    assert conn.execute("SELECT COUNT(*) FROM images").fetchone()[0] == 0


def test_a_picture_and_its_find_are_written_together(conn):
    image_id, inserted = image_helpers.insert_image_with_discovery(conn, EVIDENCE_ID, dict(IMAGE), dict(FIND))
    conn.commit()

    assert inserted is True
    finds = conn.execute("SELECT image_id, discovered_by FROM image_discoveries").fetchall()
    assert [tuple(row) for row in finds] == [(image_id, "foremost_carver")]
