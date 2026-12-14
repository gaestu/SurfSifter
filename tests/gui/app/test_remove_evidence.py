"""
Tests for Remove Evidence functionality.

Tests the RemoveEvidenceDialog and evidence removal logic.
"""
import pytest
import sqlite3
import tempfile
import shutil
from pathlib import Path
from unittest.mock import MagicMock, patch

from PySide6.QtWidgets import QApplication, QDialog

from app.common.dialogs.remove_evidence import RemoveEvidenceDialog


# Ensure QApplication exists for Qt widgets
@pytest.fixture(scope="module")
def qapp():
    """Create QApplication for the test module."""
    app = QApplication.instance()
    if app is None:
        app = QApplication([])
    yield app


class TestRemoveEvidenceDialog:
    """Tests for RemoveEvidenceDialog."""

    def test_dialog_creation_with_evidences(self, qapp):
        """Test dialog creates successfully with evidence list."""
        evidences = [
            {"id": 1, "label": "Test Evidence 1", "source_path": "/path/to/evidence1.E01"},
            {"id": 2, "label": "Test Evidence 2", "source_path": "/path/to/evidence2.E01"},
        ]

        def mock_get_counts(ev_id):
            return {"urls": 100, "images": 50, "browser_history": 25}

        dialog = RemoveEvidenceDialog(evidences, mock_get_counts)

        assert dialog is not None
        assert dialog.windowTitle() == "Remove Evidence"
        assert len(dialog.radio_buttons) == 2
        assert dialog.selected_evidence_id is None
        assert dialog.remove_button.isEnabled() is False

    def test_dialog_creation_no_evidences(self, qapp):
        """Test dialog handles empty evidence list."""
        dialog = RemoveEvidenceDialog([], lambda x: {})

        assert dialog is not None
        assert not hasattr(dialog, 'radio_buttons') or len(getattr(dialog, 'radio_buttons', {})) == 0
        assert dialog.remove_button.isEnabled() is False

    def test_selection_enables_remove_button(self, qapp):
        """Test selecting an evidence enables the remove button."""
        evidences = [
            {"id": 1, "label": "Test Evidence", "source_path": "/path/to/evidence.E01"},
        ]

        counts_called = []
        def mock_get_counts(ev_id):
            counts_called.append(ev_id)
            return {"urls": 10}

        dialog = RemoveEvidenceDialog(evidences, mock_get_counts)

        # Simulate clicking the radio button
        radio = dialog.radio_buttons[1]
        radio.setChecked(True)
        dialog._on_selection_changed(radio)

        assert dialog.selected_evidence_id == 1
        assert dialog.remove_button.isEnabled() is True
        assert 1 in counts_called

    def test_get_selected_evidence(self, qapp):
        """Test get_selected_evidence returns correct evidence dict."""
        evidences = [
            {"id": 1, "label": "Evidence A", "source_path": "/path/a.E01"},
            {"id": 2, "label": "Evidence B", "source_path": "/path/b.E01"},
        ]

        dialog = RemoveEvidenceDialog(evidences, lambda x: {})

        # No selection
        assert dialog.get_selected_evidence() is None

        # Select evidence 2
        radio = dialog.radio_buttons[2]
        radio.setChecked(True)
        dialog._on_selection_changed(radio)

        selected = dialog.get_selected_evidence()
        assert selected is not None
        assert selected["id"] == 2
        assert selected["label"] == "Evidence B"

    def test_summary_display(self, qapp):
        """Test summary updates with correct data counts."""
        evidences = [
            {"id": 1, "label": "Test", "source_path": "/test.E01"},
        ]

        def mock_get_counts(ev_id):
            return {
                "urls": 500,
                "images": 200,
                "browser_history": 1000,
                "cookies": 50,
                "other_table": 25,
            }

        dialog = RemoveEvidenceDialog(evidences, mock_get_counts)

        # Select and trigger summary update
        radio = dialog.radio_buttons[1]
        radio.setChecked(True)
        dialog._on_selection_changed(radio)

        # Check summary label contains expected counts
        summary_text = dialog.summary_label.text()
        assert "500" in summary_text  # URLs
        assert "200" in summary_text  # Images
        assert "1,000" in summary_text  # Browser history (formatted with comma)


class TestEvidenceRemovalIntegration:
    """Integration tests for evidence removal (requires file system)."""

    def test_evidence_folder_structure(self, tmp_path):
        """Test we understand the evidence folder structure correctly."""
        from core.database.manager import slugify_label

        evidence_id = 1
        evidence_label = "Test Evidence"

        # Create expected folder structure
        slug = slugify_label(evidence_label, evidence_id)
        assert slug == "test-evidence"

        case_folder = tmp_path / "test_case"
        case_folder.mkdir()

        evidence_folder = case_folder / "evidences" / slug
        evidence_folder.mkdir(parents=True)

        # Create evidence database
        evidence_db = evidence_folder / f"evidence_{slug}.sqlite"
        evidence_db.touch()

        # Create thumbnails folder
        thumbs = evidence_folder / "thumbnails"
        thumbs.mkdir()
        (thumbs / "test.jpg").touch()

        # Create downloads folder
        downloads = evidence_folder / "_downloads"
        downloads.mkdir()
        (downloads / "file.html").touch()

        # Create evidence log
        logs_dir = case_folder / "logs"
        logs_dir.mkdir()
        evidence_log = logs_dir / f"evidence_{evidence_id}.log"
        evidence_log.touch()

        # Verify structure exists
        assert evidence_folder.exists()
        assert evidence_db.exists()
        assert evidence_log.exists()

        # Simulate removal: the folder goes, the log stays
        shutil.rmtree(evidence_folder)

        assert not evidence_folder.exists()
        assert evidence_log.exists()

    def test_slugify_label_function(self):
        """Test slugify_label produces expected slugs."""
        from core.database.manager import slugify_label

        # Basic label
        assert slugify_label("My Evidence", 1) == "my-evidence"

        # Label with special characters - parentheses become dashes, duplicates collapsed
        assert slugify_label("Test (Copy)", 2) == "test-copy"

        # Label starting with number gets 'ev-' prefix
        assert slugify_label("4Dell Latitude CPi", 3) == "ev-4dell-latitude-cpi"


# ---------------------------------------------------------------------------
# What is deleted and what stays (#149)
# ---------------------------------------------------------------------------


def test_the_summary_says_that_the_log_files_stay(qtbot):
    dialog = RemoveEvidenceDialog(
        [{"id": 3, "label": "Suspect Laptop", "source_path": "/mnt/suspect.E01"}], lambda _id: {"urls": 3}
    )
    qtbot.addWidget(dialog)
    dialog.radio_buttons[3].click()

    summary = dialog.summary_label.text()
    assert "Also deleted, with the evidence folder</b> evidences/suspect-laptop/:" in summary
    assert "Evidence log file<" not in summary
    assert "<b>Kept:</b>" in summary
    assert "logs/evidence_3.log and the numbered files beside it" in summary


def test_the_confirmation_says_what_is_deleted_and_what_stays(qtbot, monkeypatch):
    from PySide6.QtWidgets import QMessageBox

    shown = []

    def warning(parent, title, text, *args):
        shown.append((title, text))
        return QMessageBox.No

    monkeypatch.setattr(QMessageBox, "warning", staticmethod(warning))
    dialog = RemoveEvidenceDialog([{"id": 3, "label": "Suspect", "source_path": "/mnt/s.E01"}], lambda _id: {})
    qtbot.addWidget(dialog)
    dialog.radio_buttons[3].click()

    dialog._confirm_removal()

    assert shown == [(
        "Confirm Evidence Removal",
        "Are you sure you want to permanently remove:\n\n  Suspect\n\n"
        "This deletes its evidence folder with the evidence database and the extracted files, "
        "and cannot be undone. The log files of the evidence (logs/evidence_3.log) stay in the case folder.",
    )]
    assert dialog.result() != QDialog.Accepted


# ---------------------------------------------------------------------------
# Remove Evidence in the main window keeps the log files (#149)
# ---------------------------------------------------------------------------


@pytest.fixture
def case_window(qtbot, tmp_path, monkeypatch):
    """A shown MainWindow with a case of two evidences; a message box fails the test."""
    import app.main as main_module
    import core.tool_discovery as tool_discovery
    from PySide6.QtCore import QCoreApplication, QEvent, QThreadPool
    from PySide6.QtWidgets import QMessageBox

    from app.features.urls.tab import UrlsTab
    from tests.fixtures.url_fixtures import build_url_fixture_case

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)

    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))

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
    window.case_fixture = case
    yield window

    window.close()
    QThreadPool.globalInstance().waitForDone(10000)
    QCoreApplication.processEvents()
    window.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


def _open_files() -> list:
    """The files this process has open (Linux)."""
    import os

    folder = Path("/proc/self/fd")
    paths = []
    for entry in folder.iterdir():
        try:
            paths.append(Path(os.readlink(entry)))
        except OSError:
            pass
    return paths


def _evidence_logger(window, evidence_id):
    label = window.case_fixture.labels[evidence_id]
    return window.audit_logger.get_evidence_logger(
        evidence_id, window.db_manager.evidence_db_path(evidence_id, label, create_dirs=False)
    )


def _write_log(window, evidence_id, message):
    evidence_logger = _evidence_logger(window, evidence_id)
    evidence_logger.log_message(message, "info", "chromium_history")
    evidence_logger._logger.logger.handlers[0].flush()


def test_remove_evidence_keeps_the_log_files_and_ends_the_log(case_window):
    from core.audit_logging import EvidenceRemovedError

    window = case_window
    removed, kept = window.case_fixture.evidence_ids
    label = window.case_fixture.labels[removed]
    logs = window.case_path / "logs"
    _write_log(window, removed, "Copying History")
    _write_log(window, kept, "Copying Cookies")
    full_file = logs / f"evidence_{removed}.log.1"
    full_file.write_text("an earlier full file\n", encoding="utf-8")
    full_before = full_file.stat()
    current = logs / f"evidence_{removed}.log"
    before = current.read_text(encoding="utf-8")
    kept_before = (logs / f"evidence_{kept}.log").read_text(encoding="utf-8")

    window._remove_evidence(removed, label)

    # The files stay; the current file has one more line, the removal
    assert full_file.read_text(encoding="utf-8") == "an earlier full file\n"
    assert (full_file.stat().st_ino, full_file.stat().st_mtime_ns) == (full_before.st_ino, full_before.st_mtime_ns)
    content = current.read_text(encoding="utf-8")
    assert content.startswith(before)
    added = content[len(before):].splitlines()
    assert len(added) == 1
    assert added[0].endswith(
        f" INFO  [evidence.{removed}.removal] Evidence removed from the case: {label} "
        f"(id={removed}, path=/bench/evidence1.E01). Its folder evidences/bench-evidence-1 was deleted; "
        "the log files of the evidence are kept and this is their last line."
    )
    assert not (window.case_path / "evidences" / "bench-evidence-1").exists()
    # No file handle on them stays open, and nothing opens them again
    if Path("/proc/self/fd").is_dir():
        assert not [path for path in _open_files() if path.name.startswith(f"evidence_{removed}.log")]
    with pytest.raises(EvidenceRemovedError):
        _evidence_logger(window, removed)
    assert current.read_text(encoding="utf-8") == content
    # The other evidence logs on
    _write_log(window, kept, "Copying Bookmarks")
    assert (logs / f"evidence_{kept}.log").read_text(encoding="utf-8").startswith(kept_before)
    # The case audit log names the files that stay
    window.audit_logger.case_logger._logger.handlers[0].flush()
    case_lines = (window.case_path / "case_audit.log").read_text(encoding="utf-8").splitlines()
    assert case_lines[-1].endswith(
        f"Evidence removed: {label} (id={removed}); log files kept: "
        f"logs/evidence_{removed}.log.1, logs/evidence_{removed}.log"
    )


def test_an_evidence_added_after_a_removal_gets_a_new_id_and_a_new_log(case_window):
    """The id of an evidence is not given out again (AUTOINCREMENT), so a kept log is not continued."""
    from core.database import insert_evidence

    window = case_window
    first, last = window.case_fixture.evidence_ids
    label = window.case_fixture.labels[last]
    window._remove_evidence(last, label)
    removed_log = window.case_path / "logs" / f"evidence_{last}.log"
    content = removed_log.read_bytes()

    case_id = window.conn.execute("SELECT id FROM cases").fetchone()[0]
    new_id = insert_evidence(
        window.conn, case_id=case_id, label=label, source_path="/bench/again.E01",
        size=None, added_at_utc="2026-12-07T10:00:00Z",
    )
    window.conn.commit()
    new_logger = window.audit_logger.get_evidence_logger(
        new_id, window.db_manager.evidence_db_path(new_id, label)
    )
    new_logger.log_message("Copying History", "info", "chromium_history")
    new_logger._logger.logger.handlers[0].flush()

    assert new_id > last
    assert new_logger.log_path == window.case_path / "logs" / f"evidence_{new_id}.log"
    assert "Copying History" in new_logger.log_path.read_text(encoding="utf-8")
    assert removed_log.read_bytes() == content


def test_a_failed_removal_is_written_to_the_evidence_log(case_window, monkeypatch):
    """The line does not claim a removal: the evidence is still in the case and its log stays open."""
    import shutil as shutil_module

    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]
    _write_log(window, evidence_id, "Copying History")

    def rmtree(path, *args, **kwargs):
        raise PermissionError(13, "The process cannot access the file", str(path))

    with monkeypatch.context() as patched:
        patched.setattr(shutil_module, "rmtree", rmtree)
        with pytest.raises(PermissionError):
            window._remove_evidence(evidence_id, label)

    evidence_logger = _evidence_logger(window, evidence_id)
    evidence_logger._logger.logger.handlers[0].flush()
    lines = evidence_logger.log_path.read_text(encoding="utf-8").splitlines()
    assert lines[-1].endswith(
        f" WARNING [evidence.{evidence_id}.removal] Removal of the evidence failed while deleting its folder "
        "in the case (PermissionError: [Errno 13] The process cannot access the file: "
        f"'{window.case_path / 'evidences' / 'bench-evidence-1'}'). Part of the folder "
        "evidences/bench-evidence-1 may be deleted; the evidence is still in the case."
    )
    assert not any("Evidence removed from the case" in line for line in lines)
    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 1


class _DeleteOfEvidenceFails:
    """A case database connection on which deleting the row of an evidence fails."""

    def __init__(self, conn):
        self._conn = conn

    def __enter__(self):
        return self._conn.__enter__()

    def __exit__(self, *exc_info):
        return self._conn.__exit__(*exc_info)

    def execute(self, sql, *args):
        if sql.strip().upper().startswith("DELETE FROM EVIDENCES"):
            raise sqlite3.OperationalError("database is locked")
        return self._conn.execute(sql, *args)

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_a_removal_that_failed_at_the_record_and_is_repeated(case_window, monkeypatch):
    """The warning says that the folder was deleted; the repeated removal ends the log."""
    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]
    log_file = window.case_path / "logs" / f"evidence_{evidence_id}.log"
    _write_log(window, evidence_id, "Copying History")
    before = log_file.read_text(encoding="utf-8")

    with monkeypatch.context() as patched:
        patched.setattr(window, "conn", _DeleteOfEvidenceFails(window.conn))
        with pytest.raises(sqlite3.OperationalError):
            window._remove_evidence(evidence_id, label)
    assert not (window.case_path / "evidences" / "bench-evidence-1").exists()
    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 1

    window._remove_evidence(evidence_id, label)

    added = log_file.read_text(encoding="utf-8")[len(before):].splitlines()
    assert len(added) == 2
    assert added[0].endswith(
        f" WARNING [evidence.{evidence_id}.removal] Removal of the evidence failed while deleting its record "
        "in the case database (OperationalError: database is locked). Its folder evidences/bench-evidence-1 "
        "was deleted; the evidence is still in the case without it."
    )
    assert added[1].endswith(
        f" INFO  [evidence.{evidence_id}.removal] Evidence removed from the case: {label} "
        f"(id={evidence_id}, path=/bench/evidence1.E01). Its folder evidences/bench-evidence-1 was not there; "
        "the log files of the evidence are kept and this is their last line."
    )
    if Path("/proc/self/fd").is_dir():
        assert not [path for path in _open_files() if path.name.startswith(f"evidence_{evidence_id}.log")]
    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 0
    window.audit_logger.case_logger._logger.handlers[0].flush()
    case_lines = (window.case_path / "case_audit.log").read_text(encoding="utf-8").splitlines()
    assert case_lines[-1].endswith(
        f"Evidence removed: {label} (id={evidence_id}); log files kept: logs/evidence_{evidence_id}.log"
    )


def test_a_last_line_that_cannot_be_written_does_not_stop_the_removal(case_window, monkeypatch, caplog):
    """The removal is done; processing.log has a warning and the case audit line no list of files."""
    import logging

    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]

    def cannot_open(*args, **kwargs):
        raise PermissionError(13, "Permission denied", "logs")

    monkeypatch.setattr(window.audit_logger, "end_removed_evidence_log", cannot_open)

    with caplog.at_level(logging.WARNING, logger="surfsifter"):
        window._remove_evidence(evidence_id, label)

    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 0
    assert any(
        f"Could not write the last line of the log of evidence id={evidence_id}" in record.getMessage()
        for record in caplog.records
    )
    window.audit_logger.case_logger._logger.handlers[0].flush()
    case_lines = (window.case_path / "case_audit.log").read_text(encoding="utf-8").splitlines()
    assert case_lines[-1].endswith(f"Evidence removed: {label} (id={evidence_id})")


# ---------------------------------------------------------------------------
# Connections of the removed evidence (#175)
# ---------------------------------------------------------------------------


def _files_below(folder: Path) -> list:
    """The files below ``folder`` this process has open (Linux)."""
    folder = folder.resolve()
    return [path for path in _open_files() if path == folder or folder in path.parents]


def _run_in_pool(function) -> None:
    """Run ``function`` in a thread of the global pool and wait for it."""
    import threading

    from PySide6.QtCore import QRunnable, QThreadPool

    done = threading.Event()

    class _Task(QRunnable):
        def run(self):
            try:
                function()
            finally:
                done.set()

    QThreadPool.globalInstance().start(_Task())
    assert done.wait(10)


def _url_count(conn) -> int:
    return conn.execute("SELECT COUNT(*) FROM urls").fetchone()[0]


def _add_evidence(window, label: str) -> int:
    from core.database import insert_evidence

    case_id = window.conn.execute("SELECT id FROM cases").fetchone()[0]
    new_id = insert_evidence(
        window.conn, case_id=case_id, label=label, source_path="/bench/again.E01",
        size=None, added_at_utc="2026-12-08T10:00:00Z",
    )
    window.conn.commit()
    return new_id


def test_an_evidence_of_the_same_name_added_after_a_removal_keeps_its_rows(case_window, qtbot):
    """Remove, add again under the same name in the same session, write, close and open the case."""
    from tests.fixtures.url_fixtures import _populate_evidence

    window = case_window
    case = window.case_fixture
    removed, kept = case.evidence_ids
    label = case.labels[removed]
    # The GUI thread and a thread of the pool hold a connection of the evidence
    assert _url_count(window.db_manager.get_evidence_conn(removed, label)) == 5
    _run_in_pool(lambda: _url_count(window.db_manager.get_evidence_conn(removed, label)))
    assert window.case_data.count_urls(removed) == 5

    window._remove_evidence(removed, label)

    new_id = _add_evidence(window, label)
    conn = window.db_manager.get_evidence_conn(new_id, label)
    # Nothing of the removed evidence is shown for the new one
    assert _url_count(conn) == 0
    assert window.case_data.count_urls(new_id) == 0
    _populate_evidence(
        conn, new_id, rows=3, timestamp_every=0, tag_every=0, match_every=0, domain_count=1, batch_size=10
    )
    assert window.case_data.count_urls(new_id) == 3

    window._open_case(case.case_folder, case.case_db_path)
    qtbot.waitUntil(lambda: window.main_tabs.count() == 3, timeout=15000)

    assert window.case_data.count_urls(new_id) == 3
    db_file = window.db_manager.evidence_db_path(new_id, label, create_dirs=False)
    with sqlite3.connect(db_file) as check:
        assert check.execute("SELECT COUNT(*) FROM urls WHERE evidence_id = ?", (new_id,)).fetchone()[0] == 3
        assert check.execute("SELECT COUNT(*) FROM urls WHERE evidence_id = ?", (removed,)).fetchone()[0] == 0
    assert window.case_data.count_urls(kept) == 5


@pytest.mark.skipif(not Path("/proc/self/fd").is_dir(), reason="needs /proc/self/fd")
def test_no_file_of_the_removed_folder_stays_open_and_a_late_request_raises(case_window):
    from core.audit_logging import EvidenceRemovedError
    from core.database import DatabaseManager

    window = case_window
    removed, kept = window.case_fixture.evidence_ids
    label = window.case_fixture.labels[removed]
    folder = window.case_path / "evidences" / "bench-evidence-1"
    window.db_manager.get_evidence_conn(removed, label)
    _run_in_pool(lambda: window.db_manager.get_evidence_conn(removed, label))
    assert _files_below(folder)

    window._remove_evidence(removed, label)

    assert _files_below(folder) == []
    # A late request (a worker that is still ending, with its own manager)
    late = DatabaseManager(window.case_path, case_db_path=window.case_db_path)
    for manager in (window.db_manager, late):
        with pytest.raises(EvidenceRemovedError):
            manager.get_evidence_conn(removed, label)
    errors = []

    def late_in_pool():
        try:
            window.db_manager.get_evidence_conn(removed, label)
        except EvidenceRemovedError as exc:
            errors.append(exc)

    _run_in_pool(late_in_pool)
    assert len(errors) == 1
    assert not folder.exists()
    late.close_all()
    # The other evidence is not touched
    assert _url_count(window.db_manager.get_evidence_conn(kept, window.case_fixture.labels[kept])) == 5


def test_the_removal_is_refused_while_a_write_to_the_evidence_is_open(case_window):
    from app.main import EvidenceRemovalRefused

    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]
    scope = window.case_data.stats_write_scope(evidence_id)
    try:
        with pytest.raises(EvidenceRemovalRefused, match="is being extracted or ingested"):
            window._remove_evidence(evidence_id, label)
    finally:
        scope.close()

    assert evidence_id in window._evidence_tabs
    assert (window.case_path / "evidences" / "bench-evidence-1").exists()
    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 1
    assert not window.db_manager.is_evidence_refused(evidence_id)


def test_the_removal_stops_when_background_work_does_not_end(case_window, monkeypatch):
    """Nothing is deleted and the id is admitted again."""
    import threading

    import app.main as main_module
    from PySide6.QtCore import QRunnable, QThreadPool

    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]
    monkeypatch.setattr(main_module, "REMOVAL_WAIT_MS", 200)
    release = threading.Event()

    class _Busy(QRunnable):
        def run(self):
            release.wait(10)

    QThreadPool.globalInstance().start(_Busy())
    try:
        with pytest.raises(main_module.EvidenceRemovalRefused, match="Nothing was deleted"):
            window._remove_evidence(evidence_id, label)
    finally:
        release.set()
        QThreadPool.globalInstance().waitForDone(10000)

    assert (window.case_path / "evidences" / "bench-evidence-1" / "evidence_bench-evidence-1.sqlite").exists()
    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 1
    assert not window.db_manager.is_evidence_refused(evidence_id)
    assert _url_count(window.db_manager.get_evidence_conn(evidence_id, label)) == 5


def _case_audit_lines(window) -> list:
    window.audit_logger.case_logger._logger.handlers[0].flush()
    return (window.case_path / "case_audit.log").read_text(encoding="utf-8").splitlines()


def test_a_failed_removal_has_its_line_in_the_case_audit_log(case_window, monkeypatch):
    import shutil as shutil_module

    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]

    def rmtree(path, *args, **kwargs):
        raise PermissionError(13, "Permission denied", str(path))

    with monkeypatch.context() as patched:
        patched.setattr(shutil_module, "rmtree", rmtree)
        with pytest.raises(PermissionError):
            window._remove_evidence(evidence_id, label)

    assert _case_audit_lines(window)[-1].endswith(
        f"Removal of evidence failed: {label} (id={evidence_id}), while deleting its folder in the case "
        "(PermissionError: [Errno 13] Permission denied: "
        f"'{window.case_path / 'evidences' / 'bench-evidence-1'}'). Part of the folder "
        "evidences/bench-evidence-1 may be deleted; the evidence is still in the case."
    )
    row = window.conn.execute(
        "SELECT level, action, target_id, details_json FROM case_audit_log ORDER BY id DESC LIMIT 1"
    ).fetchone()
    assert tuple(row[:3]) == ("WARNING", "removal_failed", evidence_id)
    assert '"step": "folder"' in row[3]
    # The evidence is still in the case and its database is admitted again
    assert not window.db_manager.is_evidence_refused(evidence_id)

    with monkeypatch.context() as patched:
        patched.setattr(window, "conn", _DeleteOfEvidenceFails(window.conn))
        with pytest.raises(sqlite3.OperationalError):
            window._remove_evidence(evidence_id, label)

    assert _case_audit_lines(window)[-1].endswith(
        f"Removal of evidence failed: {label} (id={evidence_id}), while deleting its record in the case "
        "database (OperationalError: database is locked). Its folder evidences/bench-evidence-1 was deleted; "
        "the evidence is still in the case without it."
    )


def test_a_row_whose_name_gives_no_folder_name_can_be_removed(case_window):
    window = case_window
    case_id = window.conn.execute("SELECT id FROM cases").fetchone()[0]
    with window.conn:
        evidence_id = window.conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (case_id, "___", "/bench/old.E01", "2025-01-01T00:00:00Z"),
        ).lastrowid
    folders_before = sorted(path.name for path in (window.case_path / "evidences").iterdir())

    window._remove_evidence(evidence_id, "___")

    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 0
    assert sorted(path.name for path in (window.case_path / "evidences").iterdir()) == folders_before
    log_lines = (window.case_path / "logs" / f"evidence_{evidence_id}.log").read_text(encoding="utf-8").splitlines()
    assert log_lines[-1].endswith(
        f" INFO  [evidence.{evidence_id}.removal] Evidence removed from the case: ___ "
        f"(id={evidence_id}, path=/bench/old.E01). It had no evidence folder (its name gives no folder name); "
        "the log files of the evidence are kept and this is their last line."
    )
    assert _case_audit_lines(window)[-1].endswith(
        f"Evidence removed: ___ (id={evidence_id}); log files kept: logs/evidence_{evidence_id}.log"
    )


def _add_row_of_the_same_folder(window, label: str) -> int:
    """A second row whose name gives the same folder (versions up to 0.5.0-beta)."""
    case_id = window.conn.execute("SELECT id FROM cases").fetchone()[0]
    with window.conn:
        return window.conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (case_id, label, "/bench/copy.E01", "2025-01-01T00:00:00Z"),
        ).lastrowid


def test_the_removal_is_refused_while_another_row_of_its_folder_is_written(case_window):
    from app.main import EvidenceRemovalRefused

    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]
    other_id = _add_row_of_the_same_folder(window, "bench_evidence_1")
    scope = window.case_data.stats_write_scope(other_id)
    try:
        with pytest.raises(EvidenceRemovalRefused, match="'bench_evidence_1' uses the same evidence folder"):
            window._remove_evidence(evidence_id, label)
    finally:
        scope.close()

    assert evidence_id in window._evidence_tabs
    assert (window.case_path / "evidences" / "bench-evidence-1").exists()
    assert not window.db_manager.is_evidence_refused(evidence_id)

    # Without a run the removal closes the connections of both rows to the folder
    window.db_manager.get_evidence_conn(other_id, "bench_evidence_1")
    window._remove_evidence(evidence_id, label)
    assert not (window.case_path / "evidences" / "bench-evidence-1").exists()
    if Path("/proc/self/fd").is_dir():
        assert _files_below(window.case_path / "evidences" / "bench-evidence-1") == []


def test_an_error_before_the_folder_is_deleted_admits_the_evidence_again(case_window, monkeypatch):
    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    label = window.case_fixture.labels[evidence_id]

    def fails(*args, **kwargs):
        raise RuntimeError("closing failed")

    monkeypatch.setattr(window.db_manager, "close_evidence_connections", fails)
    with pytest.raises(RuntimeError, match="closing failed"):
        window._remove_evidence(evidence_id, label)

    assert not window.db_manager.is_evidence_refused(evidence_id)
    assert (window.case_path / "evidences" / "bench-evidence-1").exists()
    assert window.conn.execute("SELECT COUNT(*) FROM evidences WHERE id = ?", (evidence_id,)).fetchone()[0] == 1
    # Nothing was deleted: no failed removal in the case audit log
    assert not any("Removal of evidence failed" in line for line in _case_audit_lines(window))
