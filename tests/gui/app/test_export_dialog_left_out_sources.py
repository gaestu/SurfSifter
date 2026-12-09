"""Export Case asks before it leaves the source of an evidence out, and names it again at the end (#171).

The check of the sources runs in a thread (a source on a drive that does not
answer must not hold the window). Most tests run the thread's ``run()`` in
place, so the answer of the patched question decides at once.

The question and the summary with sources left out are a dialog with a
field that scrolls; the tests replace its ``exec()`` with one that shows it,
records what it shows and returns the answer the test set.
"""
from __future__ import annotations

import threading
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from PySide6.QtCore import QCoreApplication, QPoint, QRect
from PySide6.QtWidgets import QDialog, QDialogButtonBox, QLabel, QMessageBox, QPlainTextEdit

from tests.fixtures.markup_text import MARKUP_TEXT, label_shows, shown_text

pytestmark = pytest.mark.gui_offscreen


@pytest.fixture
def case(case_factory, tmp_path: Path):
    """A case with a reachable image and an image that is not found."""
    image = tmp_path / "images" / "disk.E01"
    image.parent.mkdir()
    image.write_bytes(b"segment" * 10)
    missing = tmp_path / "detached_drive" / "gone.E01"
    ctx = case_factory(case_id="CASE-171", evidence_label="IMAGE", source_path=str(image))
    with ctx.case_conn:
        ctx.case_conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (1, ?, ?, ?)",
            (MARKUP_TEXT, str(missing), "2026-12-09T00:00:00Z"),
        )
    ctx.case_conn.close()
    return ctx.case_dir, missing


@pytest.fixture
def started(monkeypatch):
    """Export workers that were started (their thread is not run)."""
    from app.common.dialogs.import_export import ExportWorker

    workers = []
    monkeypatch.setattr(ExportWorker, "start", lambda self: workers.append(self))
    return workers


SCREEN = QRect(0, 0, 1024, 600)


@pytest.fixture
def questions(monkeypatch):
    """What each list dialog showed, on a screen of 1024x600; the answer is set by the test."""
    from app.common import screen_fit

    screen = MagicMock()
    screen.availableGeometry.return_value = SCREEN
    monkeypatch.setattr(screen_fit, "_screen_of", lambda window: screen)
    asked = []
    state = {"answer": QDialog.Rejected}

    def exec_(dialog):
        dialog.show()
        for _ in range(5):
            QCoreApplication.processEvents()
        field = dialog.findChild(QPlainTextEdit)
        labels = [label_shows(label) for label in dialog.findChildren(QLabel)]
        buttons = dialog.findChild(QDialogButtonBox).buttons()
        asked.append({
            "title": dialog.windowTitle(),
            "labels": labels,
            "field": field.toPlainText(),
            "text": "\n\n".join([*labels[:1], field.toPlainText(), *labels[1:]]),
            "buttons": [button.text().replace("&", "") for button in buttons],
            "default": [button.text().replace("&", "") for button in buttons if button.isDefault()],
            "frame": dialog.frameGeometry(),
            "buttons_on_screen": all(
                SCREEN.contains(QRect(button.mapToGlobal(QPoint(0, 0)), button.size())) for button in buttons
            ),
            "scrolls": field.verticalScrollBar().maximum() > 0,
        })
        dialog.hide()
        return state["answer"]

    monkeypatch.setattr(QDialog, "exec", exec_)
    return asked, state


def _many_left_out(tmp_path: Path, count: int = 40):
    from core.export import SourceEvidence

    path = "/mnt/" + "p" * 295  # 300 characters
    return [SourceEvidence(index, f"EVIDENCE-{index:02d}", path, reason="not_found") for index in range(count)]


def _dialog(qtbot, monkeypatch, case_dir: Path, tmp_path: Path, *, sources: bool, check_in_place: bool = True):
    from app.common.dialogs.import_export import ExportDialog, SourceCheckWorker

    monkeypatch.setattr(ExportDialog, "_recalculate_size_estimate", lambda self: None)  # reads the case in a thread
    if check_in_place:
        monkeypatch.setattr(SourceCheckWorker, "start", lambda self: self.run())
    dialog = ExportDialog(case_dir, "CASE-171")
    qtbot.addWidget(dialog)
    dialog.show()
    dialog.dest_edit.setText(str(tmp_path / "out" / "package.zip"))
    dialog.export_button.setEnabled(True)  # as Browse... does
    dialog.include_evidence_checkbox.setChecked(sources)
    return dialog


def test_cancel_in_the_question_starts_no_export(qtbot, monkeypatch, tmp_path, case, started, questions):
    case_dir, missing = case
    asked, _state = questions
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True)

    dialog.export_button.click()

    assert len(asked) == 1
    shown = asked[0]
    assert shown["title"] == "Source Evidence Files"
    assert shown["buttons"] == ["Yes", "No"] or shown["buttons"] == ["No", "Yes"]
    assert shown["default"] == ["No"]
    assert shown["text"] == (
        "The source of these evidences will not be in the package:\n\n"
        f"- {MARKUP_TEXT}: not found at this path\n  {missing}\n\n"
        "The manifest of the package (export_manifest.json) lists them with the reason. Export without them?"
    )
    assert started == []
    assert dialog.export_button.isEnabled()


def test_yes_starts_the_export_with_the_checked_sources(qtbot, monkeypatch, tmp_path, case, started, questions):
    case_dir, _missing = case
    _asked, state = questions
    state["answer"] = QDialog.Accepted
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True)

    dialog.export_button.click()

    assert len(started) == 1
    plan = {source.label: source.reason for source in started[0].source_plan}
    assert plan == {"IMAGE": None, MARKUP_TEXT: "not_found"}


def test_no_question_when_every_source_is_taken(qtbot, monkeypatch, tmp_path, case_factory, started, questions):
    asked, _state = questions
    image = tmp_path / "disk.dd"
    image.write_bytes(b"raw image")
    ctx = case_factory(source_path=str(image))
    ctx.case_conn.close()
    dialog = _dialog(qtbot, monkeypatch, ctx.case_dir, tmp_path, sources=True)

    dialog.export_button.click()

    assert asked == []
    assert len(started) == 1
    assert [source.included for source in started[0].source_plan] == [True]


def test_without_the_option_no_source_is_checked(qtbot, monkeypatch, tmp_path, case, started, questions):
    from app.common.dialogs.import_export import SourceCheckWorker

    case_dir, _missing = case
    asked, _state = questions
    monkeypatch.setattr(SourceCheckWorker, "run", lambda self: pytest.fail("sources checked"))
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=False)

    dialog.export_button.click()

    assert asked == []
    assert len(started) == 1
    assert started[0].source_plan is None


def test_the_sources_are_checked_outside_the_gui_thread(qtbot, monkeypatch, tmp_path, case, started, questions):
    import core.export

    case_dir, _missing = case
    asked, _state = questions
    threads = []
    real_plan = core.export.plan_source_evidence

    def plan(*args, **kwargs):
        threads.append(threading.current_thread())
        return real_plan(*args, **kwargs)

    monkeypatch.setattr(core.export, "plan_source_evidence", plan)
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True, check_in_place=False)

    dialog.export_button.click()
    assert dialog.export_button.text() == "Checking sources..."
    qtbot.waitUntil(lambda: len(asked) == 1, timeout=10000)
    qtbot.waitUntil(lambda: not dialog.source_check_worker.is_running(), timeout=10000)

    assert threads and threads[0] is not threading.main_thread()
    # A Python daemon thread (a QThread shows as a _DummyThread): the program can close while a check waits
    assert type(threads[0]) is threading.Thread and threads[0].daemon
    assert started == []


def _inputs(dialog):
    return [
        dialog.export_button,
        dialog.dest_edit,
        dialog.browse_button,
        dialog.include_evidence_checkbox,
        dialog.include_artifacts_checkbox,
        dialog.include_reports_checkbox,
        dialog.include_logs_checkbox,
    ]


@pytest.mark.parametrize("outcome", ["finished with No", "failed"])
def test_the_inputs_are_disabled_while_the_sources_are_checked(qtbot, monkeypatch, tmp_path, case, started, questions, outcome):
    import app.common.dialogs.import_export as import_export
    from core.export import plan_source_evidence

    case_dir, _missing = case
    errors = []
    monkeypatch.setattr(import_export, "show_error_dialog", lambda *args, **kwargs: errors.append(args))
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True, check_in_place=False)
    monkeypatch.setattr(import_export.SourceCheckWorker, "start", lambda self: None)  # still running

    dialog.export_button.click()
    assert [widget.isEnabled() for widget in _inputs(dialog)] == [False] * 7

    if outcome == "failed":
        dialog._on_source_check_failed("no answer")
        assert len(errors) == 1
    else:
        dialog._on_source_check_finished(plan_source_evidence(case_dir, dialog._pending_export[1]))
        assert len(questions[0]) == 1
    assert [widget.isEnabled() for widget in _inputs(dialog)] == [True] * 7
    assert dialog.export_button.text() == "Export"
    assert started == []


def test_the_question_names_an_incomplete_image(qtbot, monkeypatch, tmp_path, case, started, questions):
    from core.export import SourceEvidence

    case_dir, _missing = case
    asked, _state = questions
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True)
    dialog._pending_export = (tmp_path / "out" / "package.zip", MagicMock())

    dialog._on_source_check_finished([SourceEvidence(1, "GAP", "/images/gap.E01", reason="incomplete")])

    assert "- GAP: incomplete (a segment of the image is missing)\n  /images/gap.E01" in asked[0]["field"]
    assert started == []


def test_the_summary_names_the_sources_left_out(qtbot, monkeypatch, tmp_path, case, questions):
    from core.export import ExportResult, SourceEvidence

    case_dir, missing = case
    asked, _state = questions
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True)
    result = ExportResult(
        success=True,
        export_path=tmp_path / "out" / "package.zip",
        exported_files=3,
        source_evidence=[
            SourceEvidence(1, "IMAGE", "/images/disk.E01"),
            SourceEvidence(2, MARKUP_TEXT, str(missing), reason="not_found"),
            SourceEvidence(3, "FOLDER", "/data/folder", reason="folder"),
        ],
    )

    dialog._on_export_finished(result, MagicMock())

    assert len(asked) == 1
    shown = asked[0]
    assert (shown["title"], shown["buttons"], shown["labels"]) == ("Export Complete", ["OK"], [])
    assert shown["field"] == (
        f"Successfully exported 3 files (0.0 MB) in 0.0s\n\nOutput: {tmp_path / 'out' / 'package.zip'}\n\n"
        "The source of these evidences is not in the package:\n\n"
        f"- {MARKUP_TEXT}: not found at this path\n  {missing}\n"
        "- FOLDER: a folder (folders are not exported)\n  /data/folder"
    )


def test_the_summary_says_nothing_of_sources_without_the_option(qtbot, monkeypatch, tmp_path, case):
    from core.export import ExportResult, SourceEvidence

    case_dir, _missing = case
    shown = []
    monkeypatch.setattr(QMessageBox, "information", staticmethod(lambda parent, title, text: shown.append(shown_text(text))))
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=False)
    result = ExportResult(
        success=True,
        export_path=tmp_path / "out" / "package.zip",
        source_evidence=[SourceEvidence(1, "IMAGE", "/images/disk.E01", reason="not_selected")],
    )

    dialog._on_export_finished(result, MagicMock())

    assert len(shown) == 1
    assert "not in the package" not in shown[0]


def test_the_question_with_many_sources_fits_the_screen(qtbot, monkeypatch, tmp_path, case, started, questions):
    """40 evidences left out, paths of 300 characters: a message box was 2167 pixels high."""
    case_dir, _missing = case
    asked, _state = questions
    left_out = _many_left_out(tmp_path)
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True)
    dialog._pending_export = (tmp_path / "out" / "package.zip", MagicMock())

    dialog._on_source_check_finished(left_out)

    assert len(asked) == 1
    shown = asked[0]
    assert SCREEN.contains(shown["frame"]), shown["frame"]
    assert shown["buttons_on_screen"]
    assert shown["scrolls"]
    assert shown["default"] == ["No"]
    for source in left_out:
        assert f"- {source.label}: not found at this path\n  {source.source_path}" in shown["field"]
    assert started == []


def test_the_summary_with_many_sources_fits_the_screen(qtbot, monkeypatch, tmp_path, case, questions):
    from core.export import ExportResult

    case_dir, _missing = case
    asked, _state = questions
    left_out = _many_left_out(tmp_path)
    dialog = _dialog(qtbot, monkeypatch, case_dir, tmp_path, sources=True)
    result = ExportResult(success=True, export_path=Path("/exports/" + "o" * 300 + ".zip"), source_evidence=left_out)

    dialog._on_export_finished(result, MagicMock())

    assert len(asked) == 1
    shown = asked[0]
    assert SCREEN.contains(shown["frame"]), shown["frame"]
    assert shown["buttons_on_screen"]
    assert shown["scrolls"]
    for source in left_out:
        assert f"- {source.label}: not found at this path\n  {source.source_path}" in shown["field"]
