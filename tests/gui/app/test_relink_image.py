"""Relink Image in the GUI (issue #41).

The dialog chooses an image evidence and the image in its new place; the
main window checks the image in the background and stores the new path only
after a check that passed. A refusal changes nothing and is logged.
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from PySide6.QtWidgets import QDialog

from app.common.dialogs.relink_image import RelinkImageDialog, relink_result_text
from app.services.evidence_access import is_first_segment, is_image_evidence
from core.ewf_identity import check_relink

MD5 = "9065db90ed29306f1e1264fe22312277"
SHA1 = "6efe911f12f5eeaf50dd88dc36e7bb201a6d403c"
IDENTITY = {
    "version": 1,
    "media_size": 20971520,
    "bytes_per_sector": 512,
    "number_of_sectors": 40960,
    "segment_count": 1,
    "stored_hashes": {"MD5": MD5, "SHA1": SHA1},
    "headers": {"case_number": "CASE1", "evidence_number": "EV1"},
}


def _check(*, found_size=4096, stored=None, partition_info=None, found_partitions=None):
    found = dict(IDENTITY, stored_hashes=stored or IDENTITY["stored_hashes"])
    return check_relink(
        recorded_size=4096,
        recorded_partition_info=partition_info,
        recorded_identity=dict(IDENTITY),
        found_size=found_size,
        found_partitions=found_partitions,
        found_identity=found,
        computed_hashes={"MD5": MD5, "SHA1": SHA1},
    )


# ---------------------------------------------------------------------------
# The dialog
# ---------------------------------------------------------------------------


def test_only_image_evidences_are_listed(qtbot, tmp_path):
    folder = tmp_path / "logical copy"
    folder.mkdir()
    image = tmp_path / "found.E01"
    image.write_bytes(b"x")
    evidences = [
        {"id": 1, "label": "Laptop", "source_path": "/gone/laptop.E01"},
        {"id": 2, "label": "Copy", "source_path": str(folder)},
        {"id": 3, "label": "Found", "source_path": str(image)},
    ]
    dialog = RelinkImageDialog(evidences, start_folder=tmp_path)
    qtbot.addWidget(dialog)

    assert dialog.windowTitle() == "Relink Image"
    assert sorted(dialog.radio_buttons) == [1, 3]
    assert "/gone/laptop.E01 (not found)" in dialog.radio_buttons[1].text()
    assert "(found)" in dialog.radio_buttons[3].text()
    assert dialog.folder_count == 1


def test_the_button_needs_an_evidence_and_an_image(qtbot, tmp_path):
    dialog = RelinkImageDialog([{"id": 4, "label": "Laptop", "source_path": "/gone/laptop.E01"}])
    qtbot.addWidget(dialog)
    assert not dialog.relink_button.isEnabled()

    dialog.radio_buttons[4].click()
    assert not dialog.relink_button.isEnabled()
    assert dialog.selected_evidence()["id"] == 4

    dialog.set_image_path(tmp_path / "laptop.E01")
    assert dialog.relink_button.isEnabled()
    assert dialog.selected_image() == tmp_path / "laptop.E01"
    assert dialog.image_edit.text() == str(tmp_path / "laptop.E01")


def test_browse_opens_in_the_folder_of_the_stored_path(qtbot, tmp_path, monkeypatch):
    from PySide6.QtWidgets import QFileDialog

    asked = []

    def get_open_file_name(parent, caption, folder, filters):
        asked.append(folder)
        return str(tmp_path / "new.E01"), filters

    monkeypatch.setattr(QFileDialog, "getOpenFileName", staticmethod(get_open_file_name))
    dialog = RelinkImageDialog(
        [{"id": 1, "label": "Laptop", "source_path": str(tmp_path / "laptop.E01")}],
        start_folder=Path("/case"),
    )
    qtbot.addWidget(dialog)
    dialog.browse_button.click()  # nothing chosen: the case folder
    dialog.radio_buttons[1].click()
    dialog.browse_button.click()

    assert asked == ["/case", str(tmp_path)]
    assert dialog.selected_image() == tmp_path / "new.E01"


def test_image_and_folder_evidences_are_told_apart(tmp_path):
    folder = tmp_path / "mounted.E01"
    folder.mkdir()
    assert is_image_evidence({"source_path": "/gone/disk.E01"})
    assert is_image_evidence({"source_path": "/gone/disk.e02"})
    assert not is_image_evidence({"source_path": "/gone/folder"})
    assert not is_image_evidence({"source_path": str(folder)})
    assert not is_image_evidence({"source_path": None})
    assert is_first_segment(Path("x.e01")) and is_first_segment(Path("x.E01"))
    assert not is_first_segment(Path("x.E02"))


def test_result_text_lists_each_value():
    text = relink_result_text(_check(found_size=1))
    assert text.startswith("Differs:\n• Size of the first segment file: recorded 4,096, selected image 1\n")
    assert "Same:\n• Media size: same (20,971,520)" in text
    assert "Not compared:\n• Partition table: not compared (no partitions are recorded)" in text


def test_a_line_feed_from_the_image_does_not_start_a_result_line():
    """A GPT partition name is evidence text: it cannot fake a line of the result."""
    name = "Basic data\n• Computed MD5 of the media data against the stored value: same (x)"
    partitions = [{"offset": 1048576, "length": 2048, "description": name}]
    text = relink_result_text(_check(partition_info=json.dumps(partitions), found_partitions=partitions))
    partition_line = next(line for line in text.splitlines() if line.startswith("• Partition table"))
    assert "⟦U+000A⟧• Computed MD5" in partition_line
    assert not any(line.startswith("• Computed MD5 of the media data against the stored value") for line in text.splitlines())


# ---------------------------------------------------------------------------
# The main window
# ---------------------------------------------------------------------------


@pytest.fixture
def case_window(qtbot, tmp_path, monkeypatch):
    """A shown MainWindow with a case of two image evidences; message boxes are recorded."""
    import app.main as main_module
    import core.tool_discovery as tool_discovery
    from PySide6.QtCore import QCoreApplication, QEvent, QThreadPool
    from PySide6.QtWidgets import QMessageBox

    from app.features.urls.tab import UrlsTab
    from tests.fixtures.url_fixtures import build_url_fixture_case

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)
    shown = []

    def record_box(kind):
        def box(parent, title, text, *args, **kwargs):
            shown.append((kind, title, text))
            return QMessageBox.Ok
        return staticmethod(box)

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, record_box(name))
    monkeypatch.setattr(
        main_module.PlainMessageBox, "exec", lambda self: shown.append(("plain", self.windowTitle(), self.text()))
    )

    base_dir = tmp_path / "base_dir"
    (base_dir / "config").mkdir(parents=True)
    code_root = Path(__file__).resolve().parents[3]
    for name in ("config.yml", "settings.defaults.json"):
        source = code_root / "config" / name
        if source.exists():
            shutil.copy2(source, base_dir / "config" / name)

    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=5, evidence_count=2, domain_count=2)
    window = main_module.MainWindow(base_dir)
    window.show()
    window._open_case(case.case_folder, case.case_db_path)
    qtbot.waitUntil(lambda: window.main_tabs.count() == 3, timeout=15000)
    evidence_id = case.evidence_ids[0]
    with window.conn:
        window.conn.execute(
            "UPDATE evidences SET size = 4096, ewf_info_json = ? WHERE id = ?",
            (json.dumps(IDENTITY), evidence_id),
        )
    window.case_fixture = case
    window.shown_boxes = shown
    window.relink_evidence_id = evidence_id
    yield window

    window.close()
    QThreadPool.globalInstance().waitForDone(10000)
    QCoreApplication.processEvents()
    window.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


def _run(window, qtbot, image_path: Path) -> None:
    evidence = window.case_data.get_evidence(window.relink_evidence_id)
    window._start_relink_check(evidence, image_path)
    qtbot.waitUntil(lambda: not window._active_tasks and bool(window.shown_boxes), timeout=10000)


def _row(window):
    return window.conn.execute(
        "SELECT source_path, ewf_info_json FROM evidences WHERE id = ?", (window.relink_evidence_id,)
    ).fetchone()


def _audit(window):
    return [
        (row["level"], row["action"], json.loads(row["details_json"] or "{}"))
        for row in window.conn.execute(
            "SELECT level, action, details_json FROM case_audit_log WHERE action LIKE 'relink%' ORDER BY id"
        )
    ]


def _evidence_log(window) -> str:
    logger = window.audit_logger.get_evidence_logger(
        window.relink_evidence_id,
        window.db_manager.evidence_db_path(
            window.relink_evidence_id, window.case_fixture.labels[window.relink_evidence_id], create_dirs=False
        ),
    )
    logger._logger.logger.handlers[0].flush()
    return logger.log_path.read_text(encoding="utf-8")


def test_a_check_that_passed_stores_the_new_path(case_window, qtbot, tmp_path, monkeypatch):
    from app.services.relink_image_worker import RelinkImageCheckTask

    window = case_window
    monkeypatch.setattr(RelinkImageCheckTask, "run_task", lambda self: _check())
    new_path = tmp_path / "archive" / "evidence1.E01"
    # The File List found no image before the relink (its context menu was opened)
    tab = window.main_tabs.widget(window._evidence_tabs[window.relink_evidence_id])
    tab.property("file_list_tab")._evidence_has_source = False

    _run(window, qtbot, new_path)

    source_path, ewf_info_json = _row(window)
    assert source_path == str(new_path)
    assert json.loads(ewf_info_json)["computed_hashes"] == {"MD5": MD5, "SHA1": SHA1}
    [(level, action, details)] = _audit(window)
    assert (level, action) == ("INFO", "relinked")
    assert details["old_source_path"] == "/bench/evidence1.E01"
    assert details["new_source_path"] == str(new_path)
    assert details["passed"] is True
    assert json.loads(details["old_ewf_info_json"]) == IDENTITY  # the record before the relink
    log = _evidence_log(window)
    assert f"Evidence image relinked from /bench/evidence1.E01 to {new_path}" in log
    [(kind, title, text)] = window.shown_boxes
    assert (kind, title) == ("information", "Image Relinked")
    assert str(new_path) in text and "Same:" in text
    # The Extractors tab mounts the new image on its next run
    tab = window.main_tabs.widget(window._evidence_tabs[window.relink_evidence_id])
    extraction_tab = tab.property("extraction_tab")
    assert extraction_tab.current_evidence["source_path"] == str(new_path)
    assert extraction_tab.evidence_fs is None
    # The File List checks the source again for its export
    assert tab.property("file_list_tab")._evidence_has_source is None
    # The Case tab lists the evidence with its new image
    listed = {e["id"]: e["source_path"] for e in window.case_info_tab.evidence_list_widget._evidences}
    assert listed[window.relink_evidence_id] == str(new_path)


def test_a_check_with_a_difference_changes_nothing(case_window, qtbot, tmp_path, monkeypatch):
    from app.services.relink_image_worker import RelinkImageCheckTask

    window = case_window
    monkeypatch.setattr(
        RelinkImageCheckTask, "run_task", lambda self: _check(stored={"MD5": "0" * 32, "SHA1": SHA1})
    )
    before = tuple(_row(window))

    _run(window, qtbot, tmp_path / "other.E01")

    assert tuple(_row(window)) == before
    [(level, action, details)] = _audit(window)
    assert (level, action) == ("WARNING", "relink_refused")
    assert details["reason"] == "The selected image differs from the image of the evidence."
    assert details["passed"] is False
    assert "Evidence image not relinked" in _evidence_log(window)
    [(kind, title, text)] = window.shown_boxes
    assert (kind, title) == ("plain", "Image Not Relinked")
    assert "Differs:\n• MD5 stored in the image: recorded" in text


@pytest.mark.parametrize(
    "error, reason",
    [
        ("cancel", "The check was cancelled."),
        ("read", "The selected image could not be checked: Unable to open"),
    ],
)
def test_a_check_that_did_not_end_changes_nothing(case_window, qtbot, tmp_path, monkeypatch, error, reason):
    from app.services.relink_image_worker import RelinkImageCheckTask
    from app.services.workers import TaskCancelled

    def run_task(self):
        if error == "cancel":
            raise TaskCancelled()
        raise OSError("Unable to open")

    window = case_window
    monkeypatch.setattr(RelinkImageCheckTask, "run_task", run_task)
    before = tuple(_row(window))

    _run(window, qtbot, tmp_path / "disk.E01")

    assert tuple(_row(window)) == before
    assert [(a[1], a[2]["reason"]) for a in _audit(window)] == [("relink_refused", reason)]


def test_a_result_after_cancel_is_not_used(case_window, qtbot, tmp_path, monkeypatch):
    from app.services.relink_image_worker import RelinkImageCheckTask

    def run_task(self):
        self.cancel()  # Cancel pressed while the last read ended
        return _check()

    window = case_window
    monkeypatch.setattr(RelinkImageCheckTask, "run_task", run_task)
    before = tuple(_row(window))

    _run(window, qtbot, tmp_path / "disk.E01")

    assert tuple(_row(window)) == before
    assert [a[2]["reason"] for a in _audit(window)] == ["The check was cancelled."]


def test_relink_is_refused_while_the_evidence_is_written(case_window, qtbot, tmp_path, monkeypatch):
    from app.services.relink_image_worker import RelinkImageCheckTask

    window = case_window
    started = []
    monkeypatch.setattr(RelinkImageCheckTask, "run_task", lambda self: started.append(1) or _check())
    scope = window.case_data.stats_write_scope(window.relink_evidence_id)
    try:
        _run(window, qtbot, tmp_path / "disk.E01")
    finally:
        scope.close()

    assert started == []
    assert _row(window)["source_path"] == "/bench/evidence1.E01"
    assert "is being extracted or ingested" in _audit(window)[0][2]["reason"]


def test_a_run_started_during_the_check_refuses_the_relink(case_window, qtbot, tmp_path, monkeypatch):
    from app.services.relink_image_worker import RelinkImageCheckTask

    window = case_window
    scopes = []
    monkeypatch.setattr(RelinkImageCheckTask, "run_task", lambda self: _check())
    original = window._on_relink_check_ended

    def ended(*args):
        scopes.append(window.case_data.stats_write_scope(window.relink_evidence_id))
        original(*args)

    monkeypatch.setattr(window, "_on_relink_check_ended", ended)
    try:
        _run(window, qtbot, tmp_path / "disk.E01")
    finally:
        for scope in scopes:
            scope.close()

    assert _row(window)["source_path"] == "/bench/evidence1.E01"
    assert "was started during the check" in _audit(window)[0][2]["reason"]


def test_only_the_first_segment_is_accepted(case_window, qtbot, tmp_path):
    window = case_window
    evidence = window.case_data.get_evidence(window.relink_evidence_id)
    window._start_relink_check(evidence, tmp_path / "disk.E02")

    assert not window._active_tasks
    assert _row(window)["source_path"] == "/bench/evidence1.E01"
    assert "is not the first segment" in _audit(window)[0][2]["reason"]


def test_the_dialog_lists_the_evidences_of_the_case(case_window, monkeypatch):
    import app.main as main_module

    window = case_window
    seen = []

    def exec_(dialog):
        seen.append(sorted(dialog.radio_buttons))
        return QDialog.Rejected

    monkeypatch.setattr(main_module.RelinkImageDialog, "exec", exec_)
    assert window.relink_image_button.isEnabled()
    window.relink_image_button.click()

    assert seen == [sorted(window.case_fixture.evidence_ids)]
    assert _audit(window) == []
