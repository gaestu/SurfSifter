"""Adding an image to an open case when a step fails (issue #106).

Only a failed partition detection is reported as "Partition Detection
Failed"; the evidence is then recorded once, without partitions. An error
after the evidence is recorded (building its tab, setting up the Extractors
tab) does not record it again: the row stays, the message names the step
that failed, and the tab built so far is discarded together with the URL
loaders it started (left running, they aborted the process at exit).
The sub-tab whose setup failed is not yet part of that tab; it is shut down
and deleted on its own (issue #124: left to the garbage collector, it
crashed the GUI suite at random).

A shown ``MainWindow`` with a fixture case adds a small fake ``.E01`` file;
the partition detection and the automatic file list are replaced.
"""
from __future__ import annotations

import shutil
import sqlite3
from pathlib import Path
from typing import List

import pytest
import shiboken6
from PySide6.QtCore import QCoreApplication, QEvent, QThreadPool
from PySide6.QtWidgets import QFileDialog, QMessageBox

import app.main as main_module
from app.features.extraction import ExtractionTab
from app.features.images import ImagesTab
from app.features.tags import TagsTab
from app.features.urls import UrlsTab
from app.services.query_loader import CancellableQueryWorker
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000
CODE_ROOT = Path(__file__).resolve().parents[3]
PARTITIONS = [
    {
        "index": 2,
        "length": 10**9,
        "offset": 10**6,
        "description": "NTFS / exFAT (0x07)",
        "filesystem_readable": True,
        "root_file_count": 10,
    }
]


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


@pytest.fixture
def env(qtbot, tmp_path, monkeypatch):
    """A shown MainWindow with a case of one evidence, and a fake image to add."""
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)

    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))

    warnings: List[tuple] = []
    monkeypatch.setattr(
        main_module, "_show_plain_warning", lambda parent, title, text: warnings.append((title, text))
    )
    file_list_runs: List[object] = []
    monkeypatch.setattr(
        main_module.MainWindow, "_auto_generate_file_list", lambda self, tab: file_list_runs.append(tab)
    )

    # Partition detection without an image
    monkeypatch.setattr(main_module, "find_ewf_segments", lambda path: [path])
    monkeypatch.setattr(main_module, "list_ewf_partitions", lambda segments: PARTITIONS)

    image_dir = tmp_path / "images"
    image_dir.mkdir()
    images = []
    for name in ("Disk Image.E01", "Second Disk.E01"):
        image = image_dir / name
        image.write_bytes(b"EVF\x09\x0d\x0a\xff\x00")
        images.append(image)
    selected = [images[0]]
    monkeypatch.setattr(
        QFileDialog, "getOpenFileNames", staticmethod(lambda *a, **k: ([str(p) for p in selected], ""))
    )

    # URL loaders started from here on
    loaders: List[CancellableQueryWorker] = []
    original_start = CancellableQueryWorker.start

    def tracking_start(self, *args, **kwargs):
        loaders.append(self)
        return original_start(self, *args, **kwargs)

    monkeypatch.setattr(CancellableQueryWorker, "start", tracking_start)

    base_dir = tmp_path / "base_dir"
    (base_dir / "config").mkdir(parents=True)
    for name in ("config.yml", "settings.defaults.json"):
        source = CODE_ROOT / "config" / name
        if source.exists():
            shutil.copy2(source, base_dir / "config" / name)

    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=20, evidence_count=1, domain_count=3)
    window = main_module.MainWindow(base_dir)
    window.show()
    window._open_case(case.case_folder, case.case_db_path)
    qtbot.waitUntil(lambda: window.main_tabs.count() == 2, timeout=TIMEOUT_MS)
    _settle()
    loaders.clear()

    class Env:
        pass

    e = Env()
    e.window = window
    e.case = case
    e.images = images
    e.selected = selected
    e.warnings = warnings
    e.file_list_runs = file_list_runs
    e.loaders = loaders
    e.qtbot = qtbot
    e.monkeypatch = monkeypatch
    yield e

    window.close()
    QThreadPool.globalInstance().waitForDone(10000)
    QCoreApplication.processEvents()
    window.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


def _new_rows(env) -> list:
    """Evidence rows added by the test: (id, label, has partition_info)."""
    conn = sqlite3.connect(env.case.case_db_path)
    try:
        rows = conn.execute(
            "SELECT id, label, partition_info IS NOT NULL FROM evidences ORDER BY id"
        ).fetchall()
    finally:
        conn.close()
    return [row for row in rows if row[0] not in env.case.evidence_ids]


def _fail_for_new_evidence(env, cls, name: str, *, after_original: bool = False) -> list:
    """Make ``cls.name(evidence_id, ...)`` raise for evidences the case did not have.

    With ``after_original`` the original method runs first (and may start a
    loader). Returns the list of instances made to fail.
    """
    original = getattr(cls, name)
    failed: list = []

    def failing(self, evidence_id=None, *args, **kwargs):
        if evidence_id is not None and int(evidence_id) not in env.case.evidence_ids:
            failed.append(self)
            if after_original:
                original(self, evidence_id, *args, **kwargs)
            raise RuntimeError("simulated failure")
        return original(self, evidence_id, *args, **kwargs)

    env.monkeypatch.setattr(cls, name, failing)
    return failed


def _assert_loaders_stopped(env) -> None:
    env.qtbot.waitUntil(lambda: not any(w.isRunning() for w in env.loaders), timeout=TIMEOUT_MS)


def test_success_records_the_evidence_once(env):
    env.window._add_evidence_dialog()

    rows = _new_rows(env)
    assert [(label, has_partitions) for _, label, has_partitions in rows] == [("Disk Image", 1)]
    assert env.warnings == []
    assert env.window.main_tabs.count() == 3
    assert list(env.window._evidence_tabs) == [*env.case.evidence_ids, rows[0][0]]
    assert len(env.file_list_runs) == 1
    assert env.window._evidence_log_widgets.get(rows[0][0]) is not None


def test_a_file_that_is_not_a_first_segment_is_not_added(env):
    """Only the first segment of an image (.E01) is added; one message names the others (#196)."""
    folder = env.images[0].parent
    others = [folder / name for name in ("Disk Image.E02", "split.001", "disk.dd", "new.Ex01")]
    for path in others:
        path.write_bytes(b"not a first segment")
    env.selected[:] = [others[0], others[1], env.images[0], others[2], others[3]]

    env.window._add_evidence_dialog()

    rows = _new_rows(env)
    assert [(label, has_partitions) for _, label, has_partitions in rows] == [("Disk Image", 1)]
    assert [title for title, _ in env.warnings] == ["Not Added"]
    text = env.warnings[0][1]
    assert text == (
        "These files were not added:\n\n"
        + "\n".join(f"- {path}" for path in others)
        + "\n\nAn image is added by its first segment (.E01); its other segments (.E02, …) are "
        "found beside it. Other image formats (raw or split raw such as .dd or .001, Ex01) are not "
        "supported. A folder is added with Add Folder."
    )
    assert env.window.main_tabs.count() == 3
    assert len(env.file_list_runs) == 1


def test_failed_partition_detection_records_the_evidence_once(env):
    def failing_detection(segments):
        raise OSError("cannot read partition table")

    env.monkeypatch.setattr(main_module, "list_ewf_partitions", failing_detection)

    env.window._add_evidence_dialog()

    rows = _new_rows(env)
    assert [(label, has_partitions) for _, label, has_partitions in rows] == [("Disk Image", 0)]
    assert [title for title, _ in env.warnings] == ["Partition Detection Failed"]
    assert "cannot read partition table" in env.warnings[0][1]
    assert env.window.main_tabs.count() == 3
    # The File List extractor detects the partitions itself
    assert len(env.file_list_runs) == 1


def test_failure_while_building_the_tab_keeps_one_row_and_names_the_step(env):
    _fail_for_new_evidence(env, ImagesTab, "set_evidence")

    env.window._add_evidence_dialog()

    rows = _new_rows(env)
    assert [(label, has_partitions) for _, label, has_partitions in rows] == [("Disk Image", 1)]
    titles = [title for title, _ in env.warnings]
    assert titles == ["Evidence Tab Failed"]
    assert "Partition Detection Failed" not in titles
    text = env.warnings[0][1]
    assert "building the evidence tab failed" in text
    assert "simulated failure" in text
    assert "Disk Image.E01" in text
    assert "File List" in text  # the automatic file list did not run
    assert env.window.main_tabs.count() == 2
    assert rows[0][0] not in env.window._evidence_tabs
    assert rows[0][0] not in env.window._evidence_log_widgets
    assert env.file_list_runs == []
    # The URLs tab was built before the Images tab failed; its loaders end
    assert env.loaders, "the URLs tab of the new evidence started no loader"
    _assert_loaders_stopped(env)


def test_failure_after_the_tab_was_shown_removes_the_tab(env):
    original = ExtractionTab.set_current_case

    def failing(self, *args, **kwargs):
        if int(self.evidence_id) not in env.case.evidence_ids:
            raise RuntimeError("simulated failure")
        return original(self, *args, **kwargs)

    env.monkeypatch.setattr(ExtractionTab, "set_current_case", failing)

    env.window._add_evidence_dialog()

    rows = _new_rows(env)
    assert len(rows) == 1
    assert [title for title, _ in env.warnings] == ["Evidence Tab Failed"]
    assert "setting up the Extractors tab failed" in env.warnings[0][1]
    assert env.window.main_tabs.count() == 2
    assert rows[0][0] not in env.window._evidence_tabs
    assert rows[0][0] not in env.window._evidence_log_widgets
    assert env.file_list_runs == []
    _assert_loaders_stopped(env)


def test_failed_recording_is_reported_and_the_next_image_is_added(env):
    env.selected[:] = env.images
    original = main_module.MainWindow._record_evidence

    def failing_record(self, source_path, *args, **kwargs):
        if Path(source_path).name == "Disk Image.E01":
            raise sqlite3.OperationalError("database is locked")
        return original(self, source_path, *args, **kwargs)

    env.monkeypatch.setattr(main_module.MainWindow, "_record_evidence", failing_record)

    env.window._add_evidence_dialog()

    rows = _new_rows(env)
    assert [label for _, label, _ in rows] == ["Second Disk"]
    assert [title for title, _ in env.warnings] == ["Adding Evidence Failed"]
    assert "Disk Image.E01" in env.warnings[0][1]
    assert "database is locked" in env.warnings[0][1]
    assert env.window.main_tabs.count() == 3


def test_build_failure_discards_the_partly_built_tab(env):
    """Also when a case is opened: the partly built tab stops its loaders."""
    window = env.window
    new_id = max(env.case.evidence_ids) + 1
    _fail_for_new_evidence(env, ImagesTab, "set_evidence")
    shut_down: List[int] = []
    original_shutdown = UrlsTab.shutdown

    def spy_shutdown(self):
        shut_down.append(self.evidence_id)
        return original_shutdown(self)

    env.monkeypatch.setattr(UrlsTab, "shutdown", spy_shutdown)

    with pytest.raises(RuntimeError, match="simulated failure"):
        window._build_evidence_tab(new_id, "Not Recorded")

    assert shut_down == [new_id]
    assert new_id not in window._evidence_log_widgets
    _assert_loaders_stopped(env)


@pytest.mark.parametrize(
    "failing_cls, after_original, expected_shut_down",
    [
        # Fails before its own setup; the URLs tab was added before it
        (ImagesTab, False, ["ImagesTab", "UrlsTab"]),
        # Fails after its set_evidence started a URL loader (#106 note)
        (UrlsTab, True, ["UrlsTab"]),
        # A later sub-tab without shutdown(); URLs and Images were added before it
        (TagsTab, True, ["UrlsTab", "ImagesTab"]),
    ],
    ids=["images", "urls-after-starting-a-loader", "tags"],
)
def test_failed_sub_tab_is_shut_down_and_deleted(env, failing_cls, after_original, expected_shut_down):
    """A sub-tab whose setup fails is shut down and deleted (issue #124).

    It was never added to the evidence tab, so discarding that tab did not
    reach it; left to the garbage collector, it crashed the GUI suite.
    """
    window = env.window
    failed = _fail_for_new_evidence(env, failing_cls, "set_evidence", after_original=after_original)

    shut_down: List[object] = []
    for cls in (UrlsTab, ImagesTab):
        def spy_shutdown(self, _original=cls.shutdown):
            shut_down.append(self)
            return _original(self)

        env.monkeypatch.setattr(cls, "shutdown", spy_shutdown)

    added_pages: List[object] = []
    original_discard = main_module.MainWindow._discard_evidence_tab

    def spy_discard(self, evidence_tabs):
        added_pages.extend(evidence_tabs.widget(i) for i in range(evidence_tabs.count()))
        return original_discard(self, evidence_tabs)

    env.monkeypatch.setattr(main_module.MainWindow, "_discard_evidence_tab", spy_discard)

    env.window._add_evidence_dialog()

    assert [title for title, _ in env.warnings] == ["Evidence Tab Failed"]
    assert "simulated failure" in env.warnings[0][1]
    assert env.window.main_tabs.count() == 2
    rows = _new_rows(env)
    assert len(rows) == 1
    assert rows[0][0] not in window._evidence_log_widgets

    assert len(failed) == 1
    failed_tab = failed[0]
    assert all(page is not failed_tab for page in added_pages)
    # The failed sub-tab first, then the pages added before it, as before
    assert [type(tab).__name__ for tab in shut_down] == expected_shut_down
    if hasattr(failing_cls, "shutdown"):
        assert shut_down[0] is failed_tab
    assert env.loaders, "the URLs tab of the new evidence started no loader"
    _assert_loaders_stopped(env)

    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    assert not shiboken6.isValid(failed_tab)
    assert added_pages and not any(shiboken6.isValid(page) for page in added_pages)
