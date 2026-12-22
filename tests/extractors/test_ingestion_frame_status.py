"""The frame of an ingestion (issue #155): one transaction, replace, status.

``BaseExtractor`` puts ``extractors._shared.ingestion_frame`` around the
``run_ingestion`` of every extractor class. Covered here, with small
extractor classes written for the test:

- every class gets the frame, also a class derived from another extractor
  and a class that calls the ``run_ingestion`` of its base;
- the status rules: ``success``, ``partial``, ``error``, ``cancelled``;
- what the database holds afterwards: the new rows once, or the rows of
  the earlier ingestion;
- the result: records counted in the database, rows written and replaced
  per table, what is missing, tags carried over and lost;
- the statistics get the status after the commit or the rollback.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Callable, List, Optional

import pytest

from core.database.helpers.ingestion_rows import RemovedMatches
from core.database.helpers.transactions import commits_held
from extractors._shared.ingestion_frame import (
    IngestionResult,
    as_ingestion_result,
    ingestion_frame,
)
from extractors.base import BaseExtractor, ExtractorMetadata

NAME = "frame_test_extractor"
EVIDENCE = 1


class Callbacks:
    """Records what the ingestion reported; ``cancelled`` is the Cancel of the user."""

    def __init__(self) -> None:
        self.errors: List[str] = []
        self.logs: List[tuple] = []
        self.cancelled = False

    def on_progress(self, *args, **kwargs):
        pass

    def on_step(self, *args, **kwargs):
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error, details=""):
        self.errors.append(f"{error}: {details}" if details else error)

    def is_cancelled(self) -> bool:
        return self.cancelled

    def messages(self, level: Optional[str] = None) -> List[str]:
        return [message for entry_level, message in self.logs if level in (None, entry_level)]


class FrameTestExtractor(BaseExtractor):
    """An extractor whose ingestion is the function given to it."""

    ingestion_tables = ("urls",)

    def __init__(self, body: Callable[..., Any]) -> None:
        self.body = body

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=NAME, display_name="Frame Test", description="", category="browser",
            requires_tools=[], can_extract=True, can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs):
        return True, ""

    def can_run_ingestion(self, output_dir):
        return True, ""

    def get_config_widget(self, parent):
        return None

    def get_output_dir(self, case_root, evidence_label, config=None):
        return Path(case_root)

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        return self.body(evidence_conn, callbacks)


def add_url(conn, url, discovered_by=NAME, run_id="run-1", evidence_id=EVIDENCE) -> int:
    return conn.execute(
        "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, ?, ?, ?)",
        (evidence_id, url, discovered_by, run_id),
    ).lastrowid


def urls(conn) -> list:
    return [tuple(row) for row in conn.execute("SELECT url, discovered_by, run_id FROM urls ORDER BY id")]


def ingest(conn, body, callbacks=None, extractor_class=FrameTestExtractor) -> tuple:
    callbacks = callbacks or Callbacks()
    result = extractor_class(body).run_ingestion(Path("."), conn, EVIDENCE, {}, callbacks)
    return result, callbacks


@pytest.fixture
def conn(evidence_db):
    """An evidence database with one earlier row of the extractor and one of another."""
    add_url(evidence_db, "https://earlier.example/", run_id="run-0")
    add_url(evidence_db, "https://other.example/", discovered_by="firefox_history", run_id="run-0")
    evidence_db.commit()
    return evidence_db


EARLIER = [
    ("https://earlier.example/", NAME, "run-0"),
    ("https://other.example/", "firefox_history", "run-0"),
]
OTHER = ("https://other.example/", "firefox_history", "run-0")


def seen_by_another_connection(conn) -> list:
    path = conn.execute("PRAGMA database_list").fetchone()[2]
    other = sqlite3.connect(path)
    try:
        return urls(other)
    finally:
        other.close()


# ------------------------------------------------------- every class is framed
def test_every_extractor_class_gets_the_frame():
    assert getattr(FrameTestExtractor.run_ingestion, "__ingestion_framed__", False) is True


def test_a_class_that_inherits_run_ingestion_runs_in_the_frame(conn):
    class Derived(FrameTestExtractor):
        pass

    result, _ = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1},
                       extractor_class=Derived)

    assert isinstance(result, IngestionResult) and result.status == "success"
    assert urls(conn) == [OTHER, ("https://new.example/", NAME, "run-1")]


def test_a_class_that_calls_the_ingestion_of_its_base_is_one_ingestion(conn):
    """The inner call runs as part of the outer transaction: no second delete, one result."""
    held_inside = []

    class Derived(FrameTestExtractor):
        def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):
            add_url(evidence_conn, "https://own.example/")
            inner = super().run_ingestion(output_dir, evidence_conn, evidence_id, config, callbacks)
            held_inside.append((commits_held(evidence_conn), type(inner)))
            return {"urls": 2}

    result, _ = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://base.example/") and 1},
                       extractor_class=Derived)

    assert held_inside == [(True, dict)]
    assert result.status == "success" and result.records == 2
    assert urls(conn) == [
        OTHER, ("https://own.example/", NAME, "run-1"), ("https://base.example/", NAME, "run-1"),
    ]


def test_the_frame_is_not_applied_twice():
    framed = FrameTestExtractor.run_ingestion
    assert ingestion_frame(framed) is framed


# --------------------------------------------------------------------- success
def test_success_replaces_the_earlier_rows_of_the_extractor_only(conn):
    def body(c, callbacks):
        add_url(c, "https://new-1.example/", run_id="run-2")
        add_url(c, "https://new-2.example/", run_id="run-2")
        c.commit()
        return {"urls": 2}

    result, callbacks = ingest(conn, body)

    assert result.status == "success" and result.ok and bool(result) is True
    assert result.records == 2
    assert result.written == {"urls": 2}
    assert result.replaced == {"urls": 1}
    assert result.missing == [] and result.error == "" and result.reason == ""
    assert result.counts == {"urls": 2}  # what the extractor's own code returned
    assert urls(conn) == [
        OTHER, ("https://new-1.example/", NAME, "run-2"), ("https://new-2.example/", NAME, "run-2"),
    ]
    assert seen_by_another_connection(conn) == urls(conn)
    assert commits_held(conn) is False
    assert "Replaced 1 row(s) of earlier ingestions of this extractor" in callbacks.messages()


def test_the_records_are_counted_in_the_database_not_taken_from_the_extractor(conn):
    """An extractor's own sums count what it likes (rows parsed, files, duplicates)."""
    def body(c, callbacks):
        add_url(c, "https://new.example/")
        return {"urls": 500, "files": 3, "duplicates": 12}

    result, _ = ingest(conn, body)

    assert result.records == 1
    assert result.count_lines() == ["urls: 1"]


def test_nothing_reaches_the_file_before_the_frame_commits(conn):
    seen = []

    def body(c, callbacks):
        add_url(c, "https://new.example/")
        c.commit()  # the extractor's own commit, per file
        seen.append(seen_by_another_connection(c))
        return {"urls": 1}

    ingest(conn, body)

    assert seen == [EARLIER]
    assert seen_by_another_connection(conn) == [OTHER, ("https://new.example/", NAME, "run-1")]


def test_an_ingestion_that_writes_nothing_and_reports_nothing_is_a_success(conn):
    """An empty profile: the earlier rows are replaced by none."""
    result, _ = ingest(conn, lambda c, cb: {"urls": 0})

    assert result.status == "success" and result.records == 0
    assert urls(conn) == [OTHER]


def test_true_is_a_success(conn):
    result, _ = ingest(conn, lambda c, cb: bool(add_url(c, "https://new.example/")))

    assert result.status == "success" and result.counts == {} and result.records == 1


# ------------------------------------------------------------------- cancelled
def test_a_cancel_rolls_everything_back(conn):
    callbacks = Callbacks()

    def body(c, _callbacks):
        add_url(c, "https://new.example/")
        c.commit()
        callbacks.cancelled = True  # the user presses Cancel
        return {"urls": 1}  # most extractors leave their loop and return their counts

    result, _ = ingest(conn, body, callbacks)

    assert result.status == "cancelled" and not result.ok and bool(result) is False
    assert urls(conn) == EARLIER
    assert seen_by_another_connection(conn) == EARLIER
    assert commits_held(conn) is False
    assert callbacks.messages("warning") == [
        "Ingestion cancelled: the database was not changed, the rows of an earlier ingestion stay"
    ]
    assert callbacks.errors == []


def test_an_exception_after_a_cancel_is_a_cancel(conn):
    callbacks = Callbacks()

    def body(c, _callbacks):
        add_url(c, "https://new.example/")
        callbacks.cancelled = True
        raise InterruptedError("cancelled")

    result, _ = ingest(conn, body, callbacks)

    assert result.status == "cancelled" and result.error == ""
    assert urls(conn) == EARLIER
    assert callbacks.errors == []


# ----------------------------------------------------------------------- error
def test_an_exception_ends_error_and_keeps_the_earlier_rows(conn):
    def body(c, callbacks):
        add_url(c, "https://new.example/")
        c.commit()
        raise sqlite3.OperationalError("disk I/O error")

    result, callbacks = ingest(conn, body)

    assert result.status == "error" and not result.ok
    assert result.error == "OperationalError: disk I/O error"
    assert result.reason == result.error
    assert urls(conn) == EARLIER
    assert seen_by_another_connection(conn) == EARLIER
    assert callbacks.errors == ["Ingestion failed: OperationalError: disk I/O error"]
    assert callbacks.messages("error") == [
        "Ingestion failed: the database was not changed, the rows of an earlier ingestion stay"
    ]


@pytest.mark.parametrize("returned", [False, None])
def test_false_and_none_end_error_with_the_reported_reason(conn, returned):
    def body(c, callbacks):
        add_url(c, "https://new.example/")
        callbacks.on_error("No manifest found", "run the extraction first")
        return returned

    result, callbacks = ingest(conn, body)

    assert result.status == "error"
    assert result.error == "No manifest found: run the extraction first"
    assert urls(conn) == EARLIER
    # reported by the extractor already: not reported a second time by the frame
    assert callbacks.errors == ["No manifest found: run the extraction first"]


def test_false_without_a_reported_reason_still_names_one(conn):
    result, callbacks = ingest(conn, lambda c, cb: False)

    assert result.status == "error"
    assert result.error == "The ingestion reported a failure without a reason"
    assert callbacks.errors == ["Ingestion failed: The ingestion reported a failure without a reason"]


def test_errors_reported_and_no_row_written_end_error(conn):
    """The manifest is missing, a file is gone: the earlier rows stay."""
    def body(c, callbacks):
        callbacks.on_error("History could not be read", "database disk image is malformed")
        return {"urls": 0}

    result, _ = ingest(conn, body)

    assert result.status == "error"
    assert result.error == "History could not be read: database disk image is malformed"
    assert urls(conn) == EARLIER


def test_failed_files_and_no_row_written_end_error(conn):
    result, _ = ingest(conn, lambda c, cb: {"urls": 0, "failed_files": 2})

    assert result.status == "error"
    assert result.error == "2 file(s) could not be ingested in full; the log names them"
    assert urls(conn) == EARLIER


def test_a_wrong_declaration_ends_error_before_anything_is_deleted(conn):
    class WrongTable(FrameTestExtractor):
        ingestion_tables = ("urls", "process_log")

    result, _ = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1},
                       extractor_class=WrongTable)

    assert result.status == "error" and "never replaced" in result.error
    assert urls(conn) == EARLIER


def test_a_locked_database_ends_error_without_running_the_extractor(conn):
    path = conn.execute("PRAGMA database_list").fetchone()[2]
    conn.execute("PRAGMA busy_timeout = 100")
    other = sqlite3.connect(path)
    other.execute("BEGIN IMMEDIATE")
    ran = []
    try:
        result, callbacks = ingest(conn, lambda c, cb: ran.append(True) or {"urls": 0})
    finally:
        other.rollback()
        other.close()

    assert ran == []
    assert result.status == "error"
    assert "could not be locked for writing" in result.error
    assert callbacks.errors and callbacks.errors[0].startswith("Ingestion did not start")
    assert urls(conn) == EARLIER


def test_an_ingestion_inside_a_unit_does_not_start_and_says_why(conn):
    """No caller does this; if one did, the unit could not be taken back."""
    conn.begin_unit()
    try:
        result, _ = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1})
    finally:
        conn.end_unit(keep=False)

    assert result.status == "error"
    assert result.error == (
        "The ingestion did not start: an ingestion transaction cannot start inside a unit on this connection"
    )
    assert urls(conn) == EARLIER


# --------------------------------------------------------------------- partial
def test_errors_reported_and_rows_written_end_partial(conn):
    def body(c, callbacks):
        add_url(c, "https://new.example/")
        c.commit()
        try:
            add_url(c, "https://half-a-file.example/")
            raise sqlite3.OperationalError("disk I/O error")
        except sqlite3.Error as exc:
            c.rollback()  # the file that failed is taken back, the one before it stays
            callbacks.on_error("History of profile 2 could not be written", str(exc))
        return {"urls": 1}

    result, callbacks = ingest(conn, body)

    assert result.status == "partial" and result.ok
    assert result.missing == ["History of profile 2 could not be written: disk I/O error"]
    assert result.reason == "History of profile 2 could not be written: disk I/O error"
    assert result.records == 1
    assert urls(conn) == [OTHER, ("https://new.example/", NAME, "run-1")]
    assert callbacks.messages("warning") == [
        "Ingestion partial; missing: History of profile 2 could not be written: disk I/O error"
    ]


def test_a_rollback_of_the_extractor_does_not_bring_the_earlier_rows_back(conn):
    """The first file fails before the extractor committed anything: its rollback
    must not go back to before the delete of the frame."""
    def body(c, callbacks):
        try:
            add_url(c, "https://half-a-file.example/")
            raise sqlite3.OperationalError("disk I/O error")
        except sqlite3.Error as exc:
            c.rollback()
            callbacks.on_error("History of profile 1 could not be written", str(exc))
        add_url(c, "https://new.example/")
        c.commit()
        return {"urls": 1}

    result, _ = ingest(conn, body)

    assert result.status == "partial"
    assert result.replaced == {"urls": 1}
    assert urls(conn) == [OTHER, ("https://new.example/", NAME, "run-1")]


@pytest.mark.parametrize("counts, missing", [
    ({"urls": 1, "failed_files": 2}, "2 file(s) could not be ingested in full; the log names them"),
    ({"urls": 1, "errors": ["a.sqlite", "b.sqlite", "c.sqlite"]},
     "3 file(s) could not be ingested in full; the log names them"),
])
def test_failed_files_in_the_result_and_rows_written_end_partial(conn, counts, missing):
    def body(c, callbacks):
        add_url(c, "https://new.example/")
        return counts

    result, _ = ingest(conn, body)

    assert result.status == "partial"
    assert result.missing == [missing]


@pytest.mark.parametrize("counts", [{"urls": 1, "failed_files": 0}, {"urls": 1, "errors": []},
                                    {"urls": 1, "errors": False}])
def test_no_failed_file_is_a_success(conn, counts):
    def body(c, callbacks):
        add_url(c, "https://new.example/")
        return counts

    result, _ = ingest(conn, body)

    assert result.status == "success"


# ------------------------------------- only the list of the files was written
class InventoryExtractor(FrameTestExtractor):
    """An extractor that lists its files in the Browser Inventory."""

    ingestion_tables = ("urls", "browser_cache_inventory")


def add_inventory_row(conn, run_id="run-1", status="failed") -> int:
    return conn.execute(
        "INSERT INTO browser_cache_inventory (evidence_id, browser, artifact_type, logical_path, run_id, "
        "extracted_path, extraction_status, ingestion_status, discovered_by) "
        "VALUES (?, 'chrome', 'history', '/Users/a/History', ?, 'History', 'ok', ?, ?)",
        (EVIDENCE, run_id, status, NAME),
    ).lastrowid


def inventory(conn) -> list:
    return [tuple(row) for row in conn.execute(
        "SELECT run_id, ingestion_status FROM browser_cache_inventory ORDER BY id"
    )]


def _only_the_inventory_row(c, callbacks):
    add_inventory_row(c)
    callbacks.on_error("History could not be read", "database disk image is malformed")
    return {"urls": 0}


def test_only_the_inventory_row_and_no_earlier_rows_end_partial(evidence_db):
    """The first ingestion of a damaged file: the inventory says that the
    file was found and could not be read. Nothing is lost by keeping it."""
    result, _ = ingest(evidence_db, _only_the_inventory_row, extractor_class=InventoryExtractor)

    assert result.status == "partial" and result.ok
    assert result.missing == ["History could not be read: database disk image is malformed"]
    assert inventory(evidence_db) == [("run-1", "failed")]


def test_only_the_inventory_row_never_replaces_earlier_rows(conn):
    """A second ingestion reads nothing (the file was damaged in between):
    the rows of the first one stay, and its inventory row with them."""
    add_inventory_row(conn, run_id="run-0", status="ok")
    conn.commit()

    result, callbacks = ingest(conn, _only_the_inventory_row, extractor_class=InventoryExtractor)

    assert result.status == "error" and not result.ok
    assert result.error == "History could not be read: database disk image is malformed"
    assert urls(conn) == EARLIER
    assert inventory(conn) == [("run-0", "ok")]
    assert callbacks.messages("error") == [
        "Ingestion failed: the database was not changed, the rows of an earlier ingestion stay"
    ]


def test_an_inventory_row_and_a_read_row_replace_the_earlier_rows(conn):
    add_inventory_row(conn, run_id="run-0", status="ok")
    conn.commit()

    def body(c, callbacks):
        add_inventory_row(c)
        add_url(c, "https://new.example/")
        callbacks.on_error("History of profile 2 could not be read", "malformed")
        return {"urls": 1}

    result, _ = ingest(conn, body, extractor_class=InventoryExtractor)

    assert result.status == "partial"
    assert urls(conn) == [OTHER, ("https://new.example/", NAME, "run-1")]
    assert inventory(conn) == [("run-1", "failed")]


class CarverExtractor(FrameTestExtractor):
    """A carver: it writes the list of its carved files at ingestion."""

    ingestion_tables = ("urls", "extracted_files")


def add_carved_file(conn, run_id="run-1") -> int:
    return conn.execute(
        "INSERT INTO extracted_files (evidence_id, extractor_name, run_id, dest_rel_path, dest_filename) "
        "VALUES (?, ?, ?, 'carved/a.jpg', 'a.jpg')",
        (EVIDENCE, NAME, run_id),
    ).lastrowid


def carved_files(conn) -> list:
    return [row[0] for row in conn.execute("SELECT run_id FROM extracted_files ORDER BY id")]


@pytest.mark.parametrize("earlier_rows", [True, False])
def test_only_the_list_of_carved_files_is_an_error(evidence_db, earlier_rows):
    """Every picture failed. The list of the carved files is written all the
    same; it does not say that anything was read."""
    if earlier_rows:
        add_url(evidence_db, "https://earlier.example/", run_id="run-0")
        add_carved_file(evidence_db, run_id="run-0")
        evidence_db.commit()

    def body(c, callbacks):
        add_carved_file(c)
        callbacks.on_error("Picture a.jpg could not be ingested", "cannot identify image file")
        return {"images": 0}

    result, _ = ingest(evidence_db, body, extractor_class=CarverExtractor)

    assert result.status == "error" and result.records == 0
    assert result.error == "Picture a.jpg could not be ingested: cannot identify image file"
    assert carved_files(evidence_db) == (["run-0"] if earlier_rows else [])
    assert len(urls(evidence_db)) == (1 if earlier_rows else 0)


def test_the_list_of_carved_files_is_not_counted_as_records(evidence_db):
    def body(c, callbacks):
        add_carved_file(c)
        add_url(c, "https://new.example/")
        return {"urls": 1}

    result, _ = ingest(evidence_db, body, extractor_class=CarverExtractor)

    assert result.status == "success"
    assert result.records == 1
    assert result.written == {"urls": 1, "extracted_files": 1}


# ------------------------------------------------------------ very many errors
def test_the_errors_kept_and_the_stored_reason_have_a_limit(conn):
    """An evidence with very many damaged files: every error reaches the log
    of the run, the result and the process log keep the first ones."""
    def body(c, callbacks):
        add_url(c, "https://new.example/")
        for number in range(60):
            callbacks.on_error(f"File {number} could not be read", "x" * 3000)
        return {"urls": 1}

    result, callbacks = ingest(conn, body)

    assert result.status == "partial"
    assert len(callbacks.errors) == 60 and len(callbacks.errors[0]) > 3000
    assert len(result.missing) == 51
    assert result.missing[0].startswith("File 0 could not be read: xxx")
    assert max(len(text) for text in result.missing) <= 1004
    assert result.missing[-1] == "... and 10 more error(s); the log names them"
    assert len(result.reason) > 50_000
    assert len(result.stored_reason()) <= 4004
    assert result.stored_reason().endswith(" ...")


def test_the_stored_reason_of_a_success_is_none(conn):
    result, _ = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1})

    assert result.status == "success"
    assert result.stored_reason() is None


def test_an_error_reported_and_then_raised_is_said_once(conn):
    def body(c, callbacks):
        callbacks.on_error("History could not be read", "no such table: urls")
        raise ValueError("no such table: urls")

    result, callbacks = ingest(conn, body)

    assert result.status == "error" and result.error == "ValueError: no such table: urls"
    assert callbacks.errors == ["History could not be read: no such table: urls"]


# ------------------------------------------- what the ingestion did to the rows
def test_the_result_says_what_was_replaced_carried_and_removed(conn):
    kept = add_url(conn, "https://kept.example/", run_id="run-0")
    gone = add_url(conn, "https://gone.example/", run_id="run-0")
    _tag(conn, "Relevant", kept)
    _tag(conn, "Check", gone)
    conn.commit()

    result, _ = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://kept.example/", run_id="run-2") and 1})

    assert result.change_lines() == [
        "Earlier rows of this extractor replaced: 3",
        "Tags carried over to the new rows: 1",
        "Tags removed: 1 (their rows are not in this ingestion; the log names each)",
    ]


def test_a_first_ingestion_has_no_lines_about_replaced_rows(evidence_db):
    result, _ = ingest(evidence_db, lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1})

    assert result.status == "success"
    assert result.change_lines() == []


def test_the_lines_name_removed_pictures_and_their_hash_list_matches():
    result = IngestionResult({"images": 0})
    result.images_removed = 1234
    assert result.change_lines() == ["Pictures removed that no extractor finds any more: 1,234"]

    result.matches_removed = [
        RemovedMatches(row="filename=a.jpg, sha256=aa", lists="known", count=2),
        RemovedMatches(row="filename=b.jpg, sha256=bb", lists="known, other", count=1),
    ]
    assert result.change_lines() == [
        "Pictures removed that no extractor finds any more: 1,234",
        "Matches against hash lists removed with these pictures: 3 (the log names each picture)",
    ]


class PictureExtractor(FrameTestExtractor):
    ingestion_tables = ("image_discoveries",)


def test_a_hash_list_match_removed_with_its_picture_is_named_in_the_log(evidence_db):
    sha256 = "aa" * 32
    image_id = evidence_db.execute(
        "INSERT INTO images (evidence_id, rel_path, filename, sha256, first_discovered_by) "
        "VALUES (?, 'images/a.jpg', 'a.jpg', ?, ?)", (EVIDENCE, sha256, NAME),
    ).lastrowid
    evidence_db.execute(
        "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id) VALUES (?, ?, ?, 'run-0')",
        (EVIDENCE, image_id, NAME),
    )
    evidence_db.execute(
        "INSERT INTO hash_matches (evidence_id, image_id, db_name, db_md5, list_name) "
        "VALUES (?, ?, 'known.db', ?, 'Known pictures')", (EVIDENCE, image_id, "0" * 32),
    )
    evidence_db.commit()

    # the new ingestion does not find the picture again
    result, callbacks = ingest(evidence_db, lambda c, cb: {"images": 0}, extractor_class=PictureExtractor)

    assert result.status == "success" and result.images_removed == 1
    assert [(removed.lists, removed.count) for removed in result.matches_removed] == [("Known pictures", 1)]
    assert evidence_db.execute("SELECT COUNT(*) FROM hash_matches").fetchone()[0] == 0
    assert callbacks.messages("warning") == [
        "Hash list match removed with its picture: 1 match(es) against Known pictures "
        f"(filename=a.jpg, sha256={sha256})"
    ]
    assert "Matches against hash lists removed with these pictures: 1 (the log names each picture)" in (
        result.change_lines()
    )


# ----------------------------------------- tables that depend on the settings
class ChosenTablesExtractor(FrameTestExtractor):
    """An extractor that imports only the kinds its settings name."""

    ingestion_tables = ("urls", "emails")

    def ingestion_tables_for(self, config):
        return ("urls", "emails") if config.get("emails", True) else ("urls",)


def add_email(conn, email, run_id="run-1") -> int:
    return conn.execute(
        "INSERT INTO emails (evidence_id, email, discovered_by, run_id) VALUES (?, ?, ?, ?)",
        (EVIDENCE, email, NAME, run_id),
    ).lastrowid


def emails(conn) -> list:
    return [row[0] for row in conn.execute("SELECT email FROM emails ORDER BY id")]


@pytest.mark.parametrize("config, left", [
    ({"emails": False}, ["earlier@a.example"]),
    ({"emails": True}, []),
    ({}, []),
])
def test_rows_of_a_kind_the_ingestion_does_not_import_stay(conn, config, left):
    """Bulk Extractor and Swiftbeaver import what their settings name. An
    ingestion set to URLs only must not remove the e-mail addresses of an
    earlier one: it writes none in their place."""
    add_email(conn, "earlier@a.example", run_id="run-0")
    conn.commit()

    result = ChosenTablesExtractor(
        lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1}
    ).run_ingestion(Path("."), conn, EVIDENCE, config, Callbacks())

    assert result.status == "success"
    assert emails(conn) == left
    assert urls(conn) == [OTHER, ("https://new.example/", NAME, "run-1")]


def test_the_base_class_names_all_declared_tables_for_every_setting():
    extractor = FrameTestExtractor(lambda c, cb: {})

    assert extractor.ingestion_tables_for({}) == ("urls",)
    assert extractor.ingestion_tables_for({"anything": 1}) == ("urls",)


# ------------------------------------ columns filled at the time of the ingestion
class SeenNowExtractor(FrameTestExtractor):
    """An extractor that writes the time of the ingestion into a column."""

    ingestion_not_compared = {"urls": ("first_seen_utc",)}


@pytest.mark.parametrize("extractor_class, carried", [(SeenNowExtractor, 1), (FrameTestExtractor, 0)])
def test_a_column_the_extractor_names_does_not_cost_the_tag(conn, extractor_class, carried):
    earlier_id = conn.execute("SELECT id FROM urls WHERE discovered_by = ?", (NAME,)).fetchone()[0]
    conn.execute("UPDATE urls SET first_seen_utc = '2026-01-01T10:00:00+00:00' WHERE id = ?", (earlier_id,))
    _tag(conn, "Relevant", earlier_id)
    conn.commit()

    def body(c, callbacks):
        c.execute(
            "INSERT INTO urls (evidence_id, url, discovered_by, run_id, first_seen_utc) "
            "VALUES (?, 'https://earlier.example/', ?, 'run-1', '2026-03-03T10:00:00+00:00')",
            (EVIDENCE, NAME),
        )
        return {"urls": 1}

    result, _ = ingest(conn, body, extractor_class=extractor_class)

    assert result.status == "success"
    assert (result.tags_carried, len(result.tags_lost)) == (carried, 1 - carried)


# ------------------------------------------------------------------------ tags
def _tag(conn, name, url_id) -> None:
    tag_id = conn.execute(
        "INSERT INTO tags (evidence_id, name, name_normalized) VALUES (?, ?, ?)",
        (EVIDENCE, name, name.lower()),
    ).lastrowid
    conn.execute(
        "INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id) VALUES (?, ?, 'url', ?)",
        (tag_id, EVIDENCE, url_id),
    )


def _tagged_urls(conn) -> list:
    return [tuple(row) for row in conn.execute(
        "SELECT t.name, u.url, u.run_id FROM tag_associations ta JOIN tags t ON t.id = ta.tag_id "
        "LEFT JOIN urls u ON u.id = ta.artifact_id ORDER BY t.name"
    )]


def test_tags_are_carried_over_and_lost_tags_are_named(conn):
    kept = add_url(conn, "https://kept.example/", run_id="run-0")
    gone = add_url(conn, "https://gone.example/", run_id="run-0")
    _tag(conn, "Relevant", kept)
    _tag(conn, "Check", gone)
    conn.commit()

    result, callbacks = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://kept.example/", run_id="run-2") and 1})

    assert result.status == "success"
    assert result.tags_carried == 1
    assert [(lost.tag, lost.table) for lost in result.tags_lost] == [("Check", "urls")]
    assert _tagged_urls(conn) == [("Relevant", "https://kept.example/", "run-2")]
    warnings = callbacks.messages("warning")
    assert "1 tag(s) were removed: their rows have no equal row in this ingestion" in warnings
    assert "Tag removed: 'Check' on urls (url=https://gone.example/)" in warnings
    assert "Carried 1 tag(s) over to the new rows" in callbacks.messages("info")


def test_a_rolled_back_ingestion_leaves_the_tags_where_they_were(conn):
    earlier_id = conn.execute("SELECT id FROM urls WHERE discovered_by = ?", (NAME,)).fetchone()[0]
    _tag(conn, "Relevant", earlier_id)
    conn.commit()

    def body(c, callbacks):
        add_url(c, "https://new.example/")
        raise RuntimeError("stop")

    result, _ = ingest(conn, body)

    assert result.status == "error" and result.tags_carried == 0 and result.tags_lost == []
    assert _tagged_urls(conn) == [("Relevant", "https://earlier.example/", "run-0")]


# ------------------------------------------------------- stand-in connections
def test_a_stand_in_connection_runs_the_ingestion_without_a_database():
    """A mock in a unit test: nothing is held or deleted, the status rules still apply."""
    stand_in = object()
    seen = []

    result, _ = ingest(stand_in, lambda c, cb: seen.append(c) or {"urls": 3, "failed_files": 1})

    assert seen == [stand_in]
    assert result.status == "partial" and result.records == 3 and result.written == {}


# ---------------------------------------------------------- as_ingestion_result
def test_as_ingestion_result_keeps_a_result():
    result = IngestionResult({"urls": 1}, status="partial")
    assert as_ingestion_result(result) is result


@pytest.mark.parametrize("value, status, records", [
    ({"urls": 2, "cookies": 3}, "success", 5),
    ({}, "success", 0),
    (True, "success", 0),
    (False, "error", 0),
    (None, "error", 0),
])
def test_as_ingestion_result_reads_what_a_stand_in_returned(value, status, records):
    result = as_ingestion_result(value)

    assert (result.status, result.records) == (status, records)
    assert bool(result.error) is (status == "error")


# ------------------------------------------------------------------ statistics
class _Collector:
    def __init__(self, conn) -> None:
        self.conn = conn
        self.calls: List[tuple] = []

    def end_ingestion(self, evidence_id, extractor_name, status, *, rolled_back):
        # what another connection sees when the statistics get the outcome
        self.calls.append((extractor_name, status, rolled_back, seen_by_another_connection(self.conn)))


@pytest.mark.parametrize("body, status, rolled_back, held", [
    (lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1}, "success", False,
     [OTHER, ("https://new.example/", NAME, "run-1")]),
    (lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1, "failed_files": 1}, "partial", False,
     [OTHER, ("https://new.example/", NAME, "run-1")]),
    (lambda c, cb: False, "error", True, EARLIER),
    ("cancel", "cancelled", True, EARLIER),
])
def test_the_statistics_get_the_status_after_the_commit_or_the_rollback(
    conn, monkeypatch, body, status, rolled_back, held
):
    from core import statistics_collector

    collector = _Collector(conn)
    monkeypatch.setattr(
        statistics_collector.StatisticsCollector, "get_instance", classmethod(lambda cls: collector)
    )
    callbacks = Callbacks()
    if body == "cancel":
        def body(c, _callbacks):
            add_url(c, "https://new.example/")
            callbacks.cancelled = True
            return {"urls": 1}

    ingest(conn, body, callbacks)

    assert collector.calls == [(NAME, status, rolled_back, held)]


def test_a_failing_statistics_call_does_not_change_the_result(conn, monkeypatch):
    from core import statistics_collector

    def broken(cls):
        raise RuntimeError("statistics not available")

    monkeypatch.setattr(statistics_collector.StatisticsCollector, "get_instance", classmethod(broken))

    result, _ = ingest(conn, lambda c, cb: {"urls": add_url(c, "https://new.example/") and 1})

    assert result.status == "success"
    assert urls(conn) == [OTHER, ("https://new.example/", NAME, "run-1")]
