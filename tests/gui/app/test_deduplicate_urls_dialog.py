"""Deduplicate URLs: one analysis at a time, results only of the analysis shown (issue #211).

The dialog runs on a stand-in for ``CaseDataAccess`` whose analysis and
deduplication are held in their worker thread until the test releases them.
"""
from __future__ import annotations

import threading
import weakref
from types import SimpleNamespace
from typing import List, Optional, Tuple

import pytest

from extractors._shared.run_id import is_run_id
from PySide6.QtCore import QCoreApplication, QEvent
from PySide6.QtWidgets import QDialog, QMessageBox

from app.data import UrlDeduplicationFailed
from app.services.query_loader import wait_for_retiring_threads

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000
ASK = "Click 'Analyze' to see how many duplicates will be merged."
RUNNING = "Analyzing duplicates..."
SOURCES = ["alpha", "beta"]


class _Gate:
    """Holds one call in its thread until ``release`` is set; with ``fail`` it raises then."""

    def __init__(self) -> None:
        self.reached = threading.Event()
        self.release = threading.Event()
        self.fail: Optional[Exception] = None

    def hold(self) -> None:
        self.reached.set()
        assert self.release.wait(TIMEOUT_MS / 1000)
        if self.fail is not None:
            raise self.fail


class _CaseData:
    """Stand-in for ``CaseDataAccess``: every call is held at a gate of its own."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.analyses: List[SimpleNamespace] = []
        self.deduplications: List[SimpleNamespace] = []
        self.running = 0
        self.most_running = 0
        self.dedupe_result = {
            "total_before": 6,
            "total_after": 3,
            "duplicates_removed": 3,
            "unique_urls_affected": 3,
            "tag_associations_removed": 0,
            "process_log_error": None,
        }

    def list_url_sources(self, evidence_id):
        return list(SOURCES)

    def _call(self, calls, **arguments) -> SimpleNamespace:
        call = SimpleNamespace(gate=_Gate(), **arguments)
        with self._lock:
            calls.append(call)
            self.running += 1
            self.most_running = max(self.most_running, self.running)
        try:
            call.gate.hold()
        finally:
            with self._lock:
                self.running -= 1
        return call

    def analyze_url_duplicates(self, evidence_id, sources, *, unique_by_first_seen, unique_by_last_seen, unique_by_source):
        self._call(
            self.analyses,
            sources=list(sources),
            constraints=(unique_by_first_seen, unique_by_last_seen, unique_by_source),
        )
        return {"total": 10, "unique_count": 10 - len(sources), "duplicates": len(sources)}

    def deduplicate_urls(
        self, evidence_id, sources, *, unique_by_first_seen, unique_by_last_seen, unique_by_source, progress_callback,
        run_id,
    ):
        # Every run has a run id of its own (issue #168)
        assert is_run_id(run_id)
        self._call(
            self.deduplications,
            sources=list(sources),
            constraints=(unique_by_first_seen, unique_by_last_seen, unique_by_source),
        )
        return dict(self.dedupe_result)

    def all_gates(self) -> List[_Gate]:
        with self._lock:
            return [call.gate for call in self.analyses + self.deduplications]


@pytest.fixture
def boxes(monkeypatch) -> List[Tuple[str, str, str]]:
    """The message boxes (kind, title, text) instead of showing them; a confirmation is answered Yes."""
    shown: List[Tuple[str, str, str]] = []
    for kind in ("information", "warning", "critical"):

        def record(parent, title, text, *args, kind=kind, **kwargs):
            shown.append((kind, title, text))
            return QMessageBox.Yes

        monkeypatch.setattr(QMessageBox, kind, staticmethod(record))
    return shown


@pytest.fixture
def case_data():
    data = _CaseData()
    yield data
    for gate in data.all_gates():
        gate.release.set()


@pytest.fixture
def dialog(qtbot, case_data):
    from app.common.dialogs.deduplicate_urls import DeduplicateUrlsDialog

    created = DeduplicateUrlsDialog(case_data, 1)
    qtbot.addWidget(created)
    created.show()
    yield created
    for gate in case_data.all_gates():
        gate.release.set()
    for worker in (created._analyze_worker, created._execute_worker, created._stopped_execute_worker):
        if worker is not None:
            assert worker.wait(TIMEOUT_MS)
    assert wait_for_retiring_threads(TIMEOUT_MS)
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)


def _select(dialog, *names: str) -> None:
    for row in range(dialog.sources_list.count()):
        item = dialog.sources_list.item(row)
        item.setSelected(item.text() in names)


def _reached(calls: list, count: int) -> SimpleNamespace:
    """Wait until the ``count``-th call is held at its gate."""
    deadline = threading.Event()
    for _ in range(TIMEOUT_MS // 10):
        if len(calls) >= count:
            break
        QCoreApplication.processEvents()
        deadline.wait(0.01)
    assert len(calls) >= count
    call = calls[count - 1]
    assert call.gate.reached.wait(TIMEOUT_MS / 1000)
    return call


def _shows_running(dialog) -> bool:
    return (
        dialog.preview_label.text() == RUNNING
        and not dialog.progress_bar.isHidden()
        and not dialog.deduplicate_button.isEnabled()
    )


def _shows_ask(dialog) -> bool:
    return (
        dialog.preview_label.text() == ASK
        and dialog.progress_bar.isHidden()
        and not dialog.deduplicate_button.isEnabled()
        and dialog._analysis_result is None
    )


def _shown_analysis(qtbot, dialog) -> None:
    qtbot.waitUntil(lambda: dialog.deduplicate_button.isEnabled(), timeout=TIMEOUT_MS)
    assert dialog.progress_bar.isHidden()
    assert dialog.analyze_button.isEnabled()


# A second Analyze while the first runs


def test_a_second_analyze_while_the_first_runs_starts_nothing_beside_it(qtbot, dialog, case_data, boxes):
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    first_call = _reached(case_data.analyses, 1)
    first = weakref.ref(dialog._analyze_worker)

    # The way of the issue: one more source, Analyze again; then once more
    _select(dialog, "alpha", "beta")
    assert dialog.analyze_button.isEnabled()
    dialog.analyze_button.click()
    _select(dialog, "beta")
    dialog.analyze_button.click()

    # Nothing beside it: the running thread is kept, the last Analyze is pending
    assert dialog._analyze_worker is first()
    assert first().isRunning()
    assert dialog._pending_analysis.sources == ["beta"]
    assert len(case_data.analyses) == 1
    assert _shows_running(dialog)
    assert not dialog.analyze_button.isEnabled()

    first_call.gate.release.set()
    second_call = _reached(case_data.analyses, 2)

    # The first was waited for; its result is not shown
    assert first() is None or not first().isRunning()
    assert second_call.sources == ["beta"]
    assert dialog._pending_analysis is None
    assert _shows_running(dialog)
    assert dialog._analysis_result is None

    second_call.gate.release.set()
    _shown_analysis(qtbot, dialog)

    assert dialog._analysis_config.sources == ["beta"]
    assert dialog.preview_label.text().startswith("<b>Found 1 duplicate rows</b>")
    assert case_data.most_running == 1
    assert boxes == []


@pytest.mark.parametrize("outcome", ["result", "error"])
def test_the_result_of_a_replaced_analysis_is_not_shown(qtbot, dialog, case_data, boxes, outcome):
    """Its thread ended with the result or error still queued; a new Analyze replaced it."""
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    first_call = _reached(case_data.analyses, 1)
    first = dialog._analyze_worker
    if outcome == "error":
        first_call.gate.fail = RuntimeError("database is locked")
    first_call.gate.release.set()
    assert first.wait(TIMEOUT_MS)  # no event handled since: its signal is queued

    dialog._analyze()
    second_call = _reached(case_data.analyses, 2)
    assert dialog._analyze_worker is not first
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
    QCoreApplication.processEvents()

    assert _shows_running(dialog)
    assert dialog._analysis_result is None

    second_call.gate.release.set()
    _shown_analysis(qtbot, dialog)
    assert boxes == []


@pytest.mark.parametrize("outcome", ["result", "error"])
@pytest.mark.parametrize("change", ["selection", "constraint"])
def test_the_result_of_an_analysis_of_a_changed_configuration_is_not_shown(
    qtbot, dialog, case_data, boxes, change, outcome
):
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    call = _reached(case_data.analyses, 1)
    if change == "selection":
        _select(dialog, "alpha", "beta")
    else:
        dialog.first_seen_checkbox.setChecked(False)
    if outcome == "error":
        call.gate.fail = RuntimeError("database is locked")

    call.gate.release.set()
    qtbot.waitUntil(lambda: dialog._analyze_worker is None, timeout=TIMEOUT_MS)

    assert _shows_ask(dialog)
    assert dialog.analyze_button.isEnabled()
    assert boxes == []


def test_a_change_of_the_configuration_drops_the_pending_analysis(qtbot, dialog, case_data):
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    call = _reached(case_data.analyses, 1)
    _select(dialog, "beta")
    dialog.analyze_button.click()
    assert dialog._pending_analysis is not None

    dialog.source_checkbox.setChecked(True)
    call.gate.release.set()
    qtbot.waitUntil(lambda: dialog._analyze_worker is None, timeout=TIMEOUT_MS)

    assert dialog._pending_analysis is None
    assert len(case_data.analyses) == 1
    assert _shows_ask(dialog)


# A result of a worker that is not the dialog's current one


def _foreign_analysis():
    from app.common.dialogs.deduplicate_urls import DeduplicationAnalyzeWorker, DeduplicationConfig

    return DeduplicationAnalyzeWorker(_CaseData(), 1, DeduplicationConfig(sources=["alpha"]))


def _foreign_deduplication():
    from app.common.dialogs.deduplicate_urls import DeduplicationConfig, DeduplicationExecuteWorker

    return DeduplicationExecuteWorker(_CaseData(), 1, DeduplicationConfig(sources=["alpha"]))


_FOREIGN_ANALYSIS_DELIVERIES = {
    "analysis_complete": lambda dialog, worker: dialog._on_analysis_complete(
        worker, {"total": 10, "unique_count": 5, "duplicates": 5}
    ),
    "analysis_error": lambda dialog, worker: dialog._on_analysis_error(worker, "database is locked"),
}


@pytest.mark.parametrize("worker", ["other", "gone"])
@pytest.mark.parametrize("slot", sorted(_FOREIGN_ANALYSIS_DELIVERIES))
def test_an_analysis_slot_ignores_a_worker_that_is_not_the_current_one(
    qtbot, dialog, case_data, boxes, slot, worker
):
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    call = _reached(case_data.analyses, 1)
    current = dialog._analyze_worker

    _FOREIGN_ANALYSIS_DELIVERIES[slot](dialog, _foreign_analysis() if worker == "other" else None)

    assert dialog._analyze_worker is current
    assert current.isRunning()
    assert _shows_running(dialog)
    assert dialog._analysis_result is None
    assert boxes == []

    call.gate.release.set()
    _shown_analysis(qtbot, dialog)


_FOREIGN_DEDUPLICATION_DELIVERIES = {
    "execute_complete": lambda dialog, worker: dialog._on_execute_complete(
        worker,
        {"total_before": 9, "total_after": 1, "duplicates_removed": 8, "unique_urls_affected": 1,
         "process_log_error": None},
    ),
    "execute_error": lambda dialog, worker: dialog._on_execute_error(
        worker, UrlDeduplicationFailed("database is locked")
    ),
}


def _start_deduplication(qtbot, dialog, case_data) -> SimpleNamespace:
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    _reached(case_data.analyses, 1).gate.release.set()
    _shown_analysis(qtbot, dialog)
    dialog.deduplicate_button.click()
    return _reached(case_data.deduplications, 1)


@pytest.mark.parametrize("worker", ["other", "gone"])
@pytest.mark.parametrize("slot", sorted(_FOREIGN_DEDUPLICATION_DELIVERIES))
def test_a_deduplication_slot_ignores_a_worker_that_is_not_the_current_one(
    qtbot, dialog, case_data, boxes, slot, worker
):
    call = _start_deduplication(qtbot, dialog, case_data)
    current = dialog._execute_worker
    completed: List[bool] = []
    dialog.deduplication_complete.connect(lambda: completed.append(True))
    del boxes[:]  # the confirmation

    _FOREIGN_DEDUPLICATION_DELIVERIES[slot](dialog, _foreign_deduplication() if worker == "other" else None)

    assert boxes == []
    assert completed == []
    assert dialog.isVisible()
    assert dialog._execute_worker is current
    assert not dialog.progress_bar.isHidden()
    assert not dialog.cancel_button.isEnabled()

    call.gate.release.set()
    qtbot.waitUntil(lambda: completed == [True], timeout=TIMEOUT_MS)
    assert [box[:2] for box in boxes] == [("information", "Deduplication Complete")]
    assert dialog._execute_worker is None


# Deduplicate runs with the configuration of the analysis shown


def test_deduplicate_runs_with_the_configuration_of_the_analysis_shown(qtbot, dialog, case_data, boxes):
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    _reached(case_data.analyses, 1).gate.release.set()
    _shown_analysis(qtbot, dialog)
    # The dialog shows another selection and constraint than the analysis ran with
    dialog.sources_list.blockSignals(True)
    dialog.first_seen_checkbox.blockSignals(True)
    _select(dialog, "alpha", "beta")
    dialog.first_seen_checkbox.setChecked(False)
    dialog.sources_list.blockSignals(False)
    dialog.first_seen_checkbox.blockSignals(False)

    dialog.deduplicate_button.click()
    call = _reached(case_data.deduplications, 1)

    assert call.sources == ["alpha"]
    assert call.constraints == (True, True, False)
    kind, title, text = boxes[0]
    assert (kind, title) == ("warning", "Confirm Deduplication")
    assert "Sources affected: alpha\n" in text
    call.gate.release.set()
    qtbot.waitUntil(lambda: len(boxes) == 2, timeout=TIMEOUT_MS)


# What the boxes of a deduplication say


@pytest.mark.parametrize(
    "error, said",
    [
        (
            UrlDeduplicationFailed("disk I/O error"),
            "Failed to deduplicate URLs:\n\ndisk I/O error\n\nNo URL was changed.",
        ),
        (
            UrlDeduplicationFailed("disk I/O error", "cannot rollback"),
            "Failed to deduplicate URLs:\n\ndisk I/O error\n\n"
            "The rollback of the deduplication failed: cannot rollback\n"
            "It is not known whether URLs were changed.",
        ),
        (RuntimeError("unexpected"), "Failed to deduplicate URLs:\n\nunexpected"),
    ],
    ids=["no_url_changed", "rollback_failed", "other_error"],
)
def test_the_box_of_a_failed_deduplication_says_what_is_known(qtbot, dialog, case_data, boxes, error, said):
    call = _start_deduplication(qtbot, dialog, case_data)
    call.gate.fail = error
    call.gate.release.set()

    qtbot.waitUntil(lambda: len(boxes) == 2, timeout=TIMEOUT_MS)

    assert boxes[1] == ("critical", "Deduplication Failed", said)
    assert dialog._execute_worker is None
    assert dialog.isVisible()
    assert dialog.cancel_button.isEnabled()
    assert dialog.analyze_button.isEnabled()
    assert _shows_ask(dialog)


@pytest.mark.parametrize("process_log_error", [None, "database is locked"])
def test_a_complete_deduplication_whose_process_log_row_could_not_be_finished(
    qtbot, dialog, case_data, boxes, process_log_error
):
    case_data.dedupe_result["process_log_error"] = process_log_error
    completed: List[bool] = []
    dialog.deduplication_complete.connect(lambda: completed.append(True))
    call = _start_deduplication(qtbot, dialog, case_data)
    call.gate.release.set()

    qtbot.waitUntil(lambda: completed == [True], timeout=TIMEOUT_MS)

    said = (
        "Successfully deduplicated URLs.\n\n"
        "• URLs before: 6\n"
        "• URLs after: 3\n"
        "• Duplicates removed: 3\n"
        "• Unique URLs affected: 3"
    )
    if process_log_error is not None:
        said += "\n\nThe process log row of this deduplication could not be finished: database is locked"
    assert boxes[1] == ("information", "Deduplication Complete", said)
    assert dialog.result() == QDialog.Accepted
    assert not dialog.isVisible()


def test_closing_the_dialog_drops_the_pending_analysis(qtbot, dialog, case_data, boxes):
    _select(dialog, "alpha")
    dialog.analyze_button.click()
    call = _reached(case_data.analyses, 1)
    _select(dialog, "beta")
    dialog.analyze_button.click()
    assert dialog._pending_analysis is not None

    dialog.reject()

    assert dialog._pending_analysis is None
    call.gate.release.set()
    assert wait_for_retiring_threads(TIMEOUT_MS)
    QCoreApplication.sendPostedEvents(None, QEvent.MetaCall)
    QCoreApplication.processEvents()
    assert len(case_data.analyses) == 1
    assert boxes == []


# The tags of the removed rows (#230, #234)

TAGS_ARE_DELETED = "The tags of the removed rows are deleted with them: the row that stays keeps only its own tags."


def test_the_warning_and_the_confirmation_say_that_the_tags_of_removed_rows_are_deleted(
    qtbot, dialog, case_data, boxes
):
    from app.common.gui_text import RichLabel

    warnings = [label for label in dialog.findChildren(RichLabel) if "cannot be undone" in label.text()]
    assert len(warnings) == 1
    assert warnings[0].isVisible()
    assert TAGS_ARE_DELETED in warnings[0].text()

    call = _start_deduplication(qtbot, dialog, case_data)

    kind, title, text = boxes[0]
    assert (kind, title) == ("warning", "Confirm Deduplication")
    assert f"\n\n{TAGS_ARE_DELETED}\n\n" in text
    call.gate.release.set()
    qtbot.waitUntil(lambda: len(boxes) == 2, timeout=TIMEOUT_MS)
