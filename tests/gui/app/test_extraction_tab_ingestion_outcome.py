"""Ingest Results shows how an ingestion ended (issue #155).

The Extraction tab took every result of the worker as "completed" or, for a
failure, wrote one log line without a reason. It now reads the status of the
``IngestionResult``: complete, partial (with what is missing), failed (with
the reason) and cancelled; and other tabs are told to refresh only when the
database changed.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from PySide6.QtWidgets import QMessageBox, QProgressDialog

from app.features.extraction import ExtractionTab
from extractors._shared.ingestion_frame import IngestionResult

pytestmark = pytest.mark.gui_offscreen

EXTRACTOR = SimpleNamespace(metadata=SimpleNamespace(name="chromium_cookies", display_name="Chromium Cookies"))


class _Worker:
    def wait(self):
        return True


@pytest.fixture
def boxes(monkeypatch):
    shown = []
    for kind in ("information", "warning", "critical"):
        monkeypatch.setattr(
            QMessageBox, kind,
            lambda parent, title, text, *args, _kind=kind, **kwargs: shown.append((_kind, title, text)),
        )
    return shown


@pytest.fixture
def tab(qtbot):
    tab = ExtractionTab(1)
    qtbot.addWidget(tab)
    tab.changed = []
    tab.logged = []
    tab.data_changed.connect(lambda: tab.changed.append(True))
    tab.log_message.connect(lambda evidence_id, message: tab.logged.append(message))
    yield tab
    tab.shutdown()


def finish(tab, result) -> None:
    progress = QProgressDialog(tab)
    tab._on_ingestion_finished(EXTRACTOR, progress, _Worker(), bool(result), result)


def _result(status, **attributes) -> IngestionResult:
    result = IngestionResult({"cookies": 500, "encrypted": 7}, status=status)
    for name, value in attributes.items():
        setattr(result, name, value)
    return result


def test_success_shows_the_rows_written_and_refreshes(tab, boxes):
    finish(tab, _result("success", records=42, written={"cookies": 40, "urls": 2}))

    assert boxes == [("information", "Ingestion Complete", "Chromium Cookies completed.\n\n  cookies: 40\n  urls: 2")]
    assert tab.changed == [True]
    assert tab.logged == ["Chromium Cookies ingestion completed:\n  cookies: 40\n  urls: 2"]


def test_partial_names_what_is_missing_and_refreshes(tab, boxes):
    finish(tab, _result("partial", records=40, written={"cookies": 40},
                        missing=["Cookies of profile 2 could not be read: file is not a database"]))

    assert len(boxes) == 1
    kind, title, text = boxes[0]
    assert (kind, title) == ("warning", "Ingestion Partial")
    assert "cookies: 40" in text
    assert "Not ingested:\n  Cookies of profile 2 could not be read: file is not a database" in text
    assert tab.changed == [True]
    assert "Not ingested:" in tab.logged[0]


def test_the_box_says_what_happened_to_earlier_rows_tags_and_pictures(tab, boxes):
    """Removed tags are shown where the investigator sees them, not only in the log."""
    finish(tab, _result(
        "success", records=40, written={"cookies": 40}, replaced={"cookies": 38},
        tags_carried=3, tags_lost=[object(), object()], images_removed=1,
    ))

    changes = (
        "Earlier rows of this extractor replaced: 38\n"
        "Tags carried over to the new rows: 3\n"
        "Tags removed: 2 (their rows are not in this ingestion; the log names each)\n"
        "Pictures removed that no extractor finds any more: 1"
    )
    assert boxes == [
        ("information", "Ingestion Complete", f"Chromium Cookies completed.\n\n  cookies: 40\n\n{changes}")
    ]
    assert tab.logged == [f"Chromium Cookies ingestion completed:\n  cookies: 40\n\n{changes}"]


def test_a_partial_ingestion_says_it_too(tab, boxes):
    finish(tab, _result("partial", records=40, written={"cookies": 40}, replaced={"cookies": 38},
                        missing=["Cookies of profile 2 could not be read"]))

    (kind, title, text), = boxes
    assert (kind, title) == ("warning", "Ingestion Partial")
    assert text.endswith(
        "Not ingested:\n  Cookies of profile 2 could not be read\n\n"
        "Earlier rows of this extractor replaced: 38"
    )


def test_a_long_list_of_missing_files_is_cut_in_the_box(tab, boxes):
    missing = [f"file {number} could not be read" for number in range(40)]
    finish(tab, _result("partial", records=1, written={"cookies": 1}, missing=missing))

    text = boxes[0][2]
    assert "file 14 could not be read" in text and "file 15 could not be read" not in text
    assert "... and 25 more (see the log)" in text


def test_error_shows_the_reason_and_does_not_refresh(tab, boxes):
    finish(tab, _result("error", error="OperationalError: disk I/O error"))

    assert boxes == [(
        "critical", "Ingestion Failed",
        "Chromium Cookies failed:\n\nOperationalError: disk I/O error\n\n"
        "The database was not changed; the rows of an earlier ingestion stay.",
    )]
    assert tab.changed == []
    assert tab.logged == ["Chromium Cookies ingestion failed: OperationalError: disk I/O error"]


def test_cancelled_is_said_in_the_log_without_a_box(tab, boxes):
    finish(tab, _result("cancelled"))

    assert boxes == []
    assert tab.changed == []
    assert tab.logged == [
        "Chromium Cookies ingestion cancelled. The database was not changed; the rows of an earlier ingestion stay."
    ]


def test_a_failure_without_a_result_still_has_a_text(tab, boxes):
    """A stand-in worker that emits ``finished(False, {})``."""
    progress = QProgressDialog(tab)
    tab._on_ingestion_finished(EXTRACTOR, progress, _Worker(), False, {})

    assert [(kind, title) for kind, title, _text in boxes] == [("critical", "Ingestion Failed")]
    assert tab.changed == []
