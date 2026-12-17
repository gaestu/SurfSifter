"""Images tab: the hint about images without a perceptual hash and
Compute Missing Hashes (#164).

The tab says how many images of the evidence have no perceptual hash and
offers Compute Missing Hashes, which runs on the thread pool that Remove
Evidence waits for, reports the numbers and reads the counts again. Cancel
(or a close of the progress window) leaves the modal dialog open, saying
that the cancel is on its way, until the task has ended (as #177).
"""
from __future__ import annotations

import gc
import hashlib
import io
import sqlite3
import threading
from pathlib import Path

import pytest
from PIL import Image, ImageDraw
import shiboken6
from PySide6.QtCore import QCoreApplication, QEvent, QThreadPool, Qt
from PySide6.QtGui import QCloseEvent
from PySide6.QtWidgets import QApplication, QMessageBox, QPushButton

from app.data import STATS_IMAGES, STATS_PROCESS_LOG, CaseDataAccess, discard_case_stats_cache
from app.features.images.tab import ImagesTab
from app.features.images.workers import MissingPhashTask
from core.database import DatabaseManager, init_db
from core.phash import compute_phash

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000
EV = 1
LABEL = "EV-164"


def _png(shade: int) -> bytes:
    image = Image.linear_gradient("L").resize((70, 50)).convert("RGB")
    ImageDraw.Draw(image).ellipse((5, 5, 30 + shade, 40), fill=(200, shade, 30))
    buffer = io.BytesIO()
    image.save(buffer, "PNG")
    return buffer.getvalue()


@pytest.fixture
def phash_case(tmp_path: Path):
    """Three images: two without a hash (one copy is there, one is not), one with."""
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "PHASH_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES ('C164', 'C', '2026-01-01T00:00:00Z')"
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (1, ?, '/x.E01', '2026')",
            (LABEL,),
        )
    case_conn.close()
    discard_case_stats_cache(case_db_path)
    copy = case_dir / "evidences" / "ev-164" / "cache_simple" / "run1" / "carved_images" / "a.png"
    copy.parent.mkdir(parents=True)
    copy.write_bytes(_png(1))

    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    conn = manager.get_evidence_conn(EV, label=LABEL)
    with conn:
        for number, (rel_path, sha256, phash) in enumerate((
            # the SHA-256 of its copy
            ("run1/carved_images/a.png", hashlib.sha256(_png(1)).hexdigest(), None),
            ("run1/carved_images/gone.png", f"{2:064x}", None),
            ("run1/carved_images/b.png", f"{3:064x}", "0f0f0f0f0f0f0f0f"),
        ), start=1):
            image_id = conn.execute(
                "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, phash, first_discovered_by) "
                "VALUES (?, ?, ?, ?, ?, ?, 'cache_simple')",
                (EV, rel_path, Path(rel_path).name, f"{number:032x}", sha256, phash),
            ).lastrowid
            conn.execute(
                "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id) "
                "VALUES (?, ?, 'cache_simple', 'run-1')",
                (EV, image_id),
            )
    manager.close_all()
    data = CaseDataAccess(case_dir, case_db_path)
    yield data, case_dir, manager.evidence_db_path(EV, LABEL, create_dirs=False)
    data.close()
    discard_case_stats_cache(case_db_path)


@pytest.fixture
def tab(qtbot, phash_case):
    data, case_dir, _db = phash_case
    images_tab = ImagesTab(data, case_dir)
    qtbot.addWidget(images_tab)
    images_tab.set_evidence(EV, defer_load=True)
    images_tab._perform_deferred_load()
    qtbot.waitUntil(lambda: images_tab.source_combo.isEnabled(), timeout=TIMEOUT_MS)
    yield images_tab
    images_tab.shutdown()
    QThreadPool.globalInstance().waitForDone(TIMEOUT_MS)
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    gc.collect()


@pytest.fixture
def boxes(monkeypatch) -> list:
    shown = []
    for kind in ("information", "warning", "critical"):
        monkeypatch.setattr(
            QMessageBox,
            kind,
            staticmethod(lambda parent, title, text, *args, _kind=kind, **kwargs: shown.append((_kind, title, text))),
        )
    return shown


def test_the_hint_names_the_images_without_a_hash(tab):
    assert tab.missing_phash_row.isVisibleTo(tab)
    assert tab.missing_phash_label.text() == (
        "2 images of this evidence have no perceptual hash, so Find Similar and Clusters leave them out. "
        "Compute Missing Hashes tries to compute them from their copies in the case folder."
    )
    assert tab.compute_phash_button.text() == "Compute Missing Hashes"
    assert tab.compute_phash_button.isEnabled()


def test_the_hint_for_one_image_and_for_none(qtbot):
    images_tab = ImagesTab()
    qtbot.addWidget(images_tab)
    assert not images_tab.missing_phash_row.isVisibleTo(images_tab)

    images_tab._update_missing_phash_hint(1)
    assert images_tab.missing_phash_row.isVisibleTo(images_tab)
    assert images_tab.missing_phash_label.text() == (
        "1 image of this evidence has no perceptual hash, so Find Similar and Clusters leave it out. "
        "Compute Missing Hashes tries to compute it from its copy in the case folder."
    )

    images_tab._update_missing_phash_hint(0)
    assert not images_tab.missing_phash_row.isVisibleTo(images_tab)


def test_compute_missing_hashes_runs_on_the_thread_pool_and_reports(qtbot, tab, phash_case, boxes, monkeypatch):
    data, _case_dir, db = phash_case
    started = []
    invalidated = []
    original_invalidate = data.invalidate_stats
    monkeypatch.setattr(
        data, "invalidate_stats",
        lambda evidence_id, keys: (invalidated.append((evidence_id, tuple(keys))), original_invalidate(evidence_id, keys)),
    )
    original_start = QThreadPool.start

    def record_start(pool, runnable, *args):
        started.append((pool, runnable))
        return original_start(pool, runnable, *args)

    monkeypatch.setattr(QThreadPool, "start", record_start)

    qtbot.mouseClick(tab.compute_phash_button, Qt.LeftButton)
    qtbot.waitUntil(lambda: bool(boxes), timeout=TIMEOUT_MS)
    qtbot.waitUntil(lambda: tab.compute_phash_button.isEnabled(), timeout=TIMEOUT_MS)

    assert len(started) == 1
    pool, runnable = started[0]
    assert pool is QThreadPool.globalInstance()
    assert isinstance(runnable, MissingPhashTask)
    assert boxes == [(
        "information",
        "Compute Missing Hashes",
        "Computed the perceptual hash of 1 of 2 images.\n\n"
        "1 image: the copy was not found in the case folder (or its path could not be checked).",
    )]
    with sqlite3.connect(db) as conn:
        hashes = [row[0] for row in conn.execute("SELECT phash FROM images ORDER BY id")]
        records = conn.execute("SELECT task, command, exit_code FROM process_log").fetchall()
    assert hashes == [compute_phash(io.BytesIO(_png(1))), None, "0f0f0f0f0f0f0f0f"]
    assert records == [("compute_missing_phash", "images=2", 0)]
    # The statistics that read images and process_log are read again
    assert (EV, (STATS_IMAGES, STATS_PROCESS_LOG)) in invalidated
    # The counts are read again: one image is still without a hash
    qtbot.waitUntil(lambda: tab.missing_phash_label.text().startswith("1 image "), timeout=TIMEOUT_MS)
    assert tab._phash_task is None


def test_not_started_while_the_evidence_is_written(tab, phash_case, boxes, monkeypatch):
    data, _case_dir, _db = phash_case
    started = []
    monkeypatch.setattr(QThreadPool, "start", lambda pool, runnable, *args: started.append(runnable))
    data.stats_cache.begin_writes(EV)
    try:
        tab._compute_missing_hashes()
    finally:
        data.stats_cache.end_writes(EV)

    assert started == []
    assert boxes == [(
        "information",
        "Compute Missing Hashes",
        "This evidence is being extracted or ingested. Wait until the run has ended, "
        "then compute the missing hashes.",
    )]


def test_shutdown_cancels_the_running_task(tab, monkeypatch):
    """Closing the tab (and Remove Evidence, which closes it) cancels the task."""
    started = []
    monkeypatch.setattr(QThreadPool, "start", lambda pool, runnable, *args: started.append(runnable))
    tab._compute_missing_hashes()
    assert len(started) == 1 and tab._phash_task is started[0]
    assert tab._phash_progress is not None

    tab.shutdown()

    assert started[0].is_cancelled()
    assert tab._phash_task is None and tab._phash_progress is None


class _CloseByTheUser(QCloseEvent):
    """A close event as the window system sends it (title bar button): spontaneous
    (as in ``test_batch_cancel_pending.py``)."""

    def spontaneous(self) -> bool:  # noqa: D102
        return True


@pytest.mark.parametrize("how", ["cancel_button", "close_button"])
def test_cancel_keeps_the_modal_dialog_until_the_task_has_ended(qtbot, tab, phash_case, boxes, monkeypatch, how):
    """While the image in work is finished, the window takes no input (C1 of #164)."""
    import core.phash

    _data, _case_dir, db = phash_case
    entered, release = threading.Event(), threading.Event()
    original = core.phash.compute_phash

    def held(source):
        entered.set()
        release.wait(TIMEOUT_MS / 1000)
        return original(source)

    monkeypatch.setattr(core.phash, "compute_phash", held)

    tab._compute_missing_hashes()
    task, dialog = tab._phash_task, tab._phash_progress
    try:
        assert entered.wait(TIMEOUT_MS / 1000)
        qtbot.waitUntil(dialog.isVisible, timeout=TIMEOUT_MS)
        button = dialog.findChild(QPushButton)
        if how == "cancel_button":
            button.click()
        else:
            event = _CloseByTheUser()
            QApplication.sendEvent(dialog, event)
            assert not event.isAccepted()

        assert task.is_cancelled()
        assert dialog.isVisible()
        assert dialog.windowModality() == Qt.WindowModal
        assert button.text() == "Cancelling..."
        assert not button.isEnabled()
        assert dialog.labelText() == "Cancelling...\nThe image that is being computed is finished first."
        # A progress report after the cancel keeps the label
        tab._on_missing_phash_progress(50, "Computing perceptual hashes: 1 of 2 images")
        assert dialog.labelText() == "Cancelling...\nThe image that is being computed is finished first."
        assert tab._phash_task is task
    finally:
        release.set()
    qtbot.waitUntil(lambda: tab._phash_task is None, timeout=TIMEOUT_MS)

    assert tab._phash_progress is None
    assert not shiboken6.isValid(dialog) or not dialog.isVisible()
    # The image in work was finished and written; the next one was not started
    assert boxes == [(
        "information",
        "Compute Missing Hashes",
        "Cancelled. The perceptual hash of 1 of 2 images was computed before; these hashes are kept.",
    )]
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT exit_code, stderr FROM process_log").fetchall() == [(1, "cancelled")]


def _hold_the_first_image(monkeypatch):
    """``compute_phash`` waits in its first call until the returned event is set."""
    import core.phash

    entered, release = threading.Event(), threading.Event()
    original = core.phash.compute_phash

    def held(source):
        entered.set()
        release.wait(TIMEOUT_MS / 1000)
        return original(source)

    monkeypatch.setattr(core.phash, "compute_phash", held)
    return entered, release


def test_cancel_tasks_stops_the_run_without_the_box_of_a_cancelled_run(qtbot, tab, phash_case, boxes, monkeypatch):
    """A change of case tells the run to stop before it waits for the thread
    pool (issue #204): as Cancel, but no box holds up the change."""
    _data, _case_dir, db = phash_case
    entered, release = _hold_the_first_image(monkeypatch)

    tab._compute_missing_hashes()
    task, dialog = tab._phash_task, tab._phash_progress
    try:
        assert entered.wait(TIMEOUT_MS / 1000)

        assert tab.cancel_tasks() == ["Compute Missing Hashes"]

        assert task.is_cancelled()
        assert dialog.labelText() == "Cancelling...\nThe image that is being computed is finished first."
        assert tab.cancel_tasks() == []  # told once
    finally:
        release.set()
    qtbot.waitUntil(lambda: tab._phash_task is None, timeout=TIMEOUT_MS)

    assert boxes == []
    assert tab._phash_progress is None
    assert tab.compute_phash_button.isEnabled()
    assert not tab._phash_quiet
    assert tab.cancel_tasks() == []  # no run
    # The run finished its record as after any Cancel
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT exit_code, stderr FROM process_log").fetchall() == [(1, "cancelled")]


def test_cancel_tasks_leaves_a_run_the_user_cancelled(qtbot, tab, boxes, monkeypatch):
    """Its box is shown as after any Cancel."""
    entered, release = _hold_the_first_image(monkeypatch)

    tab._compute_missing_hashes()
    dialog = tab._phash_progress
    try:
        assert entered.wait(TIMEOUT_MS / 1000)
        qtbot.waitUntil(dialog.isVisible, timeout=TIMEOUT_MS)
        dialog.findChild(QPushButton).click()

        assert tab.cancel_tasks() == []
    finally:
        release.set()
    qtbot.waitUntil(lambda: tab._phash_task is None, timeout=TIMEOUT_MS)

    assert [(kind, title) for kind, title, _text in boxes] == [("information", "Compute Missing Hashes")]

