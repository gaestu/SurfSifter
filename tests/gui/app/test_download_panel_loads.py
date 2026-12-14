"""Background loads of the Download tab panels (issue #83).

Each of the three panels (Available, Images, Other Files) starts one load
when it is shown or refreshed and one per filter change, and none after
``shutdown()``. Before the fix the Available list loaded twice, the Images
and Other Files lists loaded again and again without end (their domain
filter was refilled after every load, which counted as a filter change), and
a closed tab still started loads from its filter timer.

The panels run on a real fixture case; worker starts are counted.
"""
from __future__ import annotations

import shutil
from pathlib import Path
from types import SimpleNamespace
from typing import List

import pytest
from PIL import Image
from PySide6.QtCore import QCoreApplication, QEvent, QThreadPool
from PySide6.QtTest import QTest
from PySide6.QtWidgets import QApplication, QMessageBox

import app.main as main_module
from app.data.case_data import CaseDataAccess
from app.features.downloads import DownloadTab
from app.features.downloads.subtab_available import AvailableDownloadsPanel
from app.features.downloads.subtab_files import DownloadedFilesPanel
from app.features.downloads.subtab_images import DownloadedImagesPanel
from app.features.downloads.workers import AvailableUrlsWorker, DownloadsListWorker, TabCountsWorker
from app.features.urls.tab import UrlsTab
from core.database import DatabaseManager
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000
CODE_ROOT = Path(__file__).resolve().parents[3]
# Longer than every debounce time of the panels (100 to 300 ms) plus a load
QUIET_MS = 700

PANELS = [
    pytest.param(AvailableDownloadsPanel, AvailableUrlsWorker, id="available"),
    pytest.param(DownloadedImagesPanel, DownloadsListWorker, id="images"),
    pytest.param(DownloadedFilesPanel, DownloadsListWorker, id="other_files"),
]
LIST_PANELS = PANELS[1:]


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


@pytest.fixture
def starts(monkeypatch) -> List[tuple]:
    """(worker class name, evidence id) of every Download worker started."""
    started: List[tuple] = []
    for cls in (AvailableUrlsWorker, DownloadsListWorker, TabCountsWorker):
        original = cls.start

        def start(self, *args, _original=original, _name=cls.__name__, **kwargs):
            started.append((_name, int(self.evidence_id)))
            return _original(self, *args, **kwargs)

        monkeypatch.setattr(cls, "start", start)
    return started


@pytest.fixture
def case_env(qtbot, tmp_path):
    """A fixture case of one evidence with its CaseDataAccess."""
    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=20, evidence_count=1, domain_count=3)
    manager = DatabaseManager(case.case_folder, case_db_path=case.case_db_path)
    case_data = CaseDataAccess(case.case_folder, db_manager=manager)
    panels: list = []

    def make(panel_class):
        panel = panel_class(case.evidence_ids[0], case_data, case.case_folder)
        panels.append(panel)
        return panel

    yield SimpleNamespace(case=case, case_data=case_data, make=make, qtbot=qtbot)

    for panel in panels:
        panel.shutdown()
        panel.close()
        panel.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    manager.close_all()


def _wait_until_loaded(qtbot, panel) -> None:
    """Wait for the running load of ``panel``, then for its result to be handled."""
    qtbot.waitUntil(
        lambda: panel._worker is not None and not panel._worker.isRunning(), timeout=TIMEOUT_MS
    )
    _settle()


def _shown_and_loaded(case_env, starts, panel_class):
    """A shown panel whose first load is over; ``starts`` is emptied."""
    panel = case_env.make(panel_class)
    panel.show()
    _wait_until_loaded(case_env.qtbot, panel)
    case_env.qtbot.wait(QUIET_MS)
    starts.clear()
    return panel


def _add_download(case_env, domain: str, file_type: str) -> None:
    """One completed download, so the domain filter of a panel has an entry."""
    evidence_id = case_env.case.evidence_ids[0]
    download_id = case_env.case_data.insert_download(
        evidence_id,
        f"https://{domain}/file-{file_type}",
        domain,
        file_type,
        f".{file_type}",
    )
    case_env.case_data.update_download_status(
        evidence_id,
        download_id,
        "completed",
        dest_path=f"downloads/{domain}-{file_type}",
        filename=f"{domain}-{file_type}",
    )


@pytest.mark.parametrize("panel_class, worker_class", PANELS)
def test_a_show_starts_one_load(case_env, starts, panel_class, worker_class) -> None:
    panel = case_env.make(panel_class)
    panel.show()
    case_env.qtbot.wait(QUIET_MS)

    assert starts == [(worker_class.__name__, case_env.case.evidence_ids[0])]


@pytest.mark.parametrize("panel_class, worker_class", PANELS)
def test_a_refresh_starts_one_load(case_env, starts, panel_class, worker_class) -> None:
    panel = _shown_and_loaded(case_env, starts, panel_class)

    panel.refresh()
    case_env.qtbot.wait(QUIET_MS)

    assert len(starts) == 1


@pytest.mark.parametrize("panel_class, worker_class", PANELS)
def test_typing_in_search_starts_one_load(case_env, starts, panel_class, worker_class) -> None:
    panel = _shown_and_loaded(case_env, starts, panel_class)

    for text in ("e", "ex", "exa"):
        panel.search_edit.setText(text)
    assert starts == []  # debounced
    case_env.qtbot.wait(QUIET_MS)

    assert len(starts) == 1
    assert panel._worker.search_text == "exa"


def test_typing_a_domain_in_available_starts_one_load(case_env, starts) -> None:
    panel = _shown_and_loaded(case_env, starts, AvailableDownloadsPanel)

    panel.domain_filter.setEditText("domain1")
    assert starts == []
    case_env.qtbot.wait(QUIET_MS)

    assert len(starts) == 1
    assert panel._worker.domain_filter == "domain1"


MARKED_DOMAIN = "zz\u202eevil.example"


def _domain_panel(case_env, starts, monkeypatch):
    """A shown Available panel whose Domain filter lists one.example and a domain with a hidden character."""
    monkeypatch.setattr(
        type(case_env.case_data),
        "list_url_domains",
        lambda self, evidence_id, limit=200: ["one.example", MARKED_DOMAIN],
    )
    panel = _shown_and_loaded(case_env, starts, AvailableDownloadsPanel)
    panel.activateWindow()
    case_env.qtbot.waitUntil(lambda: QApplication.activeWindow() is panel, timeout=TIMEOUT_MS)
    return panel


def _type_in_domain_field(case_env, panel, text: str) -> None:
    """Type ``text`` key by key into the empty Domain field (the field completes inline), then wait for the load."""
    line = panel.domain_filter.lineEdit()
    line.setFocus()
    line.clear()
    QTest.keyClicks(line, text)
    case_env.qtbot.wait(QUIET_MS)
    _wait_until_loaded(case_env.qtbot, panel)


@pytest.mark.parametrize("typed", ["zz", "ZZ"])
@pytest.mark.parametrize("refreshed", [False, True], ids=["typed", "refreshed"])
def test_typing_the_start_of_a_domain_with_a_hidden_character_filters_by_the_stored_domain(
    case_env, starts, monkeypatch, typed, refreshed
) -> None:
    """The field completes the typed start to the entry, which shows marks; the query gets the stored domain."""
    panel = _domain_panel(case_env, starts, monkeypatch)

    _type_in_domain_field(case_env, panel, typed)
    # Qt keeps the typed characters and adds the rest of the entry, with its mark
    assert panel.domain_filter.currentText() == typed + "⟦U+202E⟧evil.example"
    assert panel.domain_filter.currentData() == ""
    if refreshed:
        panel.refresh()
        case_env.qtbot.wait(QUIET_MS)
        _wait_until_loaded(case_env.qtbot, panel)
        assert panel.domain_filter.currentText() == typed + "⟦U+202E⟧evil.example"

    assert panel._worker.domain_filter == MARKED_DOMAIN


# "ON" is completed to "ONe.example": HEAD filtered by that text, now by the
# entry it is completed to; the query matches without regard to case (LIKE),
# so both find the same URLs
@pytest.mark.parametrize("typed, domain", [("on", "one.example"), ("ON", "one.example"), ("qq", "qq")])
def test_typing_the_start_of_a_domain_without_marks_or_of_no_domain_filters_as_before(
    case_env, starts, monkeypatch, typed, domain
) -> None:
    panel = _domain_panel(case_env, starts, monkeypatch)

    _type_in_domain_field(case_env, panel, typed)

    assert panel._worker.domain_filter == domain


def test_a_domain_with_a_hidden_character_is_shown_with_a_mark_and_filters_by_the_stored_domain(
    case_env, starts, monkeypatch
) -> None:
    """Issue #167: the entry shows the mark; the filter, the refill and a typed text use the stored domain."""
    marked = "na\u202eme.example"
    monkeypatch.setattr(
        type(case_env.case_data), "list_url_domains", lambda self, evidence_id, limit=200: ["one.example", marked]
    )
    panel = _shown_and_loaded(case_env, starts, AvailableDownloadsPanel)
    combo = panel.domain_filter
    index = combo.findData(marked)
    assert combo.itemText(index) == "na⟦U+202E⟧me.example"

    combo.setCurrentIndex(index)
    case_env.qtbot.waitUntil(lambda: len(starts) == 1, timeout=TIMEOUT_MS)
    _wait_until_loaded(case_env.qtbot, panel)
    assert panel._worker.domain_filter == marked

    # A refresh refills the entries and finds the picked one again by its data
    starts.clear()
    panel.refresh()
    case_env.qtbot.waitUntil(lambda: len(starts) >= 1, timeout=TIMEOUT_MS)
    _wait_until_loaded(case_env.qtbot, panel)
    case_env.qtbot.wait(QUIET_MS)
    assert combo.currentData() == marked
    assert panel._worker.domain_filter == marked

    # A typed text filters as typed, also with the character in it
    combo.setCurrentIndex(0)
    _wait_until_loaded(case_env.qtbot, panel)
    case_env.qtbot.wait(QUIET_MS)
    starts.clear()
    combo.setEditText(marked)
    case_env.qtbot.waitUntil(lambda: len(starts) == 1, timeout=TIMEOUT_MS)
    _wait_until_loaded(case_env.qtbot, panel)
    assert panel._worker.domain_filter == marked


@pytest.mark.parametrize("panel_class, worker_class", LIST_PANELS)
def test_selecting_a_domain_starts_one_load(case_env, starts, panel_class, worker_class) -> None:
    file_type = "image" if panel_class is DownloadedImagesPanel else "document"
    _add_download(case_env, "one.example", file_type)
    _add_download(case_env, "two.example", file_type)
    panel = _shown_and_loaded(case_env, starts, panel_class)
    assert [panel.domain_filter.itemData(i) for i in range(panel.domain_filter.count())] == [
        "", "one.example", "two.example",
    ]

    panel.domain_filter.setCurrentIndex(panel.domain_filter.findData("two.example"))
    case_env.qtbot.waitUntil(lambda: len(starts) == 1, timeout=TIMEOUT_MS)
    _wait_until_loaded(case_env.qtbot, panel)
    case_env.qtbot.wait(QUIET_MS)

    assert len(starts) == 1
    assert panel._worker.domain_filter == "two.example"
    # The refill after the load keeps the selection and starts nothing
    assert panel.domain_filter.currentData() == "two.example"


@pytest.mark.parametrize("panel_class, worker_class", LIST_PANELS)
def test_a_selected_domain_that_is_gone_falls_back_to_all(
    case_env, starts, monkeypatch, panel_class, worker_class
) -> None:
    file_type = "image" if panel_class is DownloadedImagesPanel else "document"
    _add_download(case_env, "one.example", file_type)
    _add_download(case_env, "two.example", file_type)
    panel = _shown_and_loaded(case_env, starts, panel_class)
    panel.domain_filter.setCurrentIndex(panel.domain_filter.findData("two.example"))
    case_env.qtbot.waitUntil(lambda: len(starts) == 1, timeout=TIMEOUT_MS)
    _wait_until_loaded(case_env.qtbot, panel)
    case_env.qtbot.wait(QUIET_MS)
    starts.clear()

    # The downloads of the selected domain are gone at the next refresh
    monkeypatch.setattr(
        type(case_env.case_data), "list_download_domains", lambda self, evidence_id: ["one.example"]
    )
    panel.refresh()
    case_env.qtbot.waitUntil(lambda: len(starts) == 2, timeout=TIMEOUT_MS)
    _wait_until_loaded(case_env.qtbot, panel)
    case_env.qtbot.wait(QUIET_MS)

    # The refresh itself, and one load for the filter that changed to "All"
    assert len(starts) == 2
    assert panel.domain_filter.currentData() == ""
    assert panel._worker.domain_filter is None


@pytest.mark.parametrize("panel_class, worker_class", PANELS)
def test_no_load_after_shutdown(case_env, starts, panel_class, worker_class) -> None:
    panel = _shown_and_loaded(case_env, starts, panel_class)

    # A filter change just before: its debounce timer is running
    panel.search_edit.setText("example")
    panel.shutdown()
    case_env.qtbot.wait(QUIET_MS)
    assert starts == []

    # Nothing wakes the panel up afterwards
    panel.search_edit.setText("other")
    panel.refresh()
    panel.hide()
    panel.show()
    case_env.qtbot.wait(QUIET_MS)
    assert starts == []


@pytest.mark.parametrize("panel_class, worker_class", PANELS)
def test_shutdown_during_the_first_load(case_env, starts, panel_class, worker_class) -> None:
    panel = case_env.make(panel_class)
    panel.show()
    assert len(starts) == 1
    panel.shutdown()
    starts.clear()

    case_env.qtbot.wait(QUIET_MS)
    assert starts == []


@pytest.mark.parametrize("panel_class, worker_class", PANELS)
def test_filter_timer_belongs_to_the_panel(case_env, panel_class, worker_class) -> None:
    panel = case_env.make(panel_class)
    assert panel._filter_timer.parent() is panel


def test_download_tab_starts_nothing_after_shutdown(case_env, starts) -> None:
    tab = DownloadTab(case_env.case.evidence_ids[0], case_env.case_data, case_env.case.case_folder)
    try:
        tab.show()
        case_env.qtbot.wait(QUIET_MS)
        # The counts of the tab labels and the Available list (the shown panel)
        assert sorted(name for name, _ in starts) == ["AvailableUrlsWorker", "TabCountsWorker"]
        starts.clear()

        tab.mark_stale()
        tab.shutdown()
        tab.refresh()
        tab.hide()
        tab.show()
        case_env.qtbot.wait(QUIET_MS)
        assert starts == []
    finally:
        tab.shutdown()
        tab.close()
        tab.deleteLater()


# ---------------------------------------------------------------------------
# Real MainWindow: the Download tab of an evidence that is removed
# ---------------------------------------------------------------------------


@pytest.fixture
def case_window(qtbot, tmp_path, monkeypatch):
    """A shown MainWindow with a case of two evidences."""
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)

    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))

    base_dir = tmp_path / "base_dir"
    (base_dir / "config").mkdir(parents=True)
    for name in ("config.yml", "settings.defaults.json"):
        source = CODE_ROOT / "config" / name
        if source.exists():
            shutil.copy2(source, base_dir / "config" / name)

    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=20, evidence_count=2, domain_count=3)
    window = main_module.MainWindow(base_dir)
    window.show()
    window._open_case(case.case_folder, case.case_db_path)
    qtbot.waitUntil(lambda: window.main_tabs.count() == 3, timeout=TIMEOUT_MS)
    _settle()
    window.case_fixture = case
    yield window

    window.close()
    QThreadPool.globalInstance().waitForDone(10000)
    QCoreApplication.processEvents()
    window.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


def _show_download_tab(window, evidence_id: int) -> DownloadTab:
    evidence_tabs = window.main_tabs.widget(window._evidence_tabs[evidence_id])
    window.main_tabs.setCurrentWidget(evidence_tabs)
    download_tab = evidence_tabs.property("download_tab")
    evidence_tabs.setCurrentWidget(download_tab)
    _settle()
    assert download_tab.isVisible()
    return download_tab


def test_removed_evidence_starts_no_download_worker(case_window, qtbot, starts) -> None:
    window = case_window
    case = window.case_fixture
    removed, kept = case.evidence_ids

    download_tab = _show_download_tab(window, removed)
    assert ("AvailableUrlsWorker", removed) in starts
    # Removed right after the show: the filter timers may still be running
    window._remove_evidence(removed, case.labels[removed])
    starts.clear()

    qtbot.wait(QUIET_MS)
    assert [entry for entry in starts if entry[1] == removed] == []
    assert download_tab.available_panel._worker is None
    assert window.main_tabs.count() == 2


def test_post_processing_results_reach_the_images_list(case_window, qtbot) -> None:
    """Perceptual hashes written after the download are loaded into the Images list.

    The Download tab is refreshed when the downloads finish, before the
    post-processing task computes the hashes. Before the fix only the endless
    reloading of the list brought them in; Find Similar reads the hash from
    the loaded rows.
    """
    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]

    image_path = window.case_path / "downloaded" / "picture.jpg"
    image_path.parent.mkdir()
    picture = Image.new("RGB", (64, 48), color=(200, 30, 30))
    picture.paste((20, 60, 220), (0, 0, 32, 48))
    picture.save(image_path, format="JPEG")
    download_id = window.case_data.insert_download(
        evidence_id, "https://one.example/picture.jpg", "one.example", "image", ".jpg"
    )
    window.case_data.update_download_status(
        evidence_id,
        download_id,
        "completed",
        dest_path="downloaded/picture.jpg",
        filename="picture.jpg",
        size_bytes=image_path.stat().st_size,
    )

    download_tab = _show_download_tab(window, evidence_id)
    images_panel = download_tab.images_panel
    download_tab.subtabs.setCurrentWidget(images_panel)
    qtbot.waitUntil(lambda: len(images_panel._downloads) == 1, timeout=TIMEOUT_MS)
    assert not images_panel._downloads[0].get("phash")

    window._start_image_post_processing(evidence_id, [(1, download_id, image_path)])

    qtbot.waitUntil(
        lambda: bool(images_panel._downloads) and bool(images_panel._downloads[0].get("phash")),
        timeout=TIMEOUT_MS,
    )
    assert images_panel._downloads[0]["width"] == 64
    # The task was kept until it finished, and is released then
    qtbot.waitUntil(lambda: not window._post_process_tasks, timeout=TIMEOUT_MS)


def test_images_reload_leaves_the_available_list_alone(case_window, qtbot, starts) -> None:
    """After post-processing only the Images list loads again."""
    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    download_tab = _show_download_tab(window, evidence_id)
    _wait_until_loaded(qtbot, download_tab.available_panel)
    qtbot.wait(QUIET_MS)
    available_load = download_tab.available_panel._worker_generation
    starts.clear()

    window._refresh_downloaded_images(evidence_id)
    window._refresh_downloaded_images(999)  # no such evidence tab: nothing happens
    qtbot.wait(QUIET_MS)

    assert starts == [("DownloadsListWorker", evidence_id)]
    assert download_tab.images_panel._worker is not None
    assert download_tab.files_panel._worker is None
    # The Available list was not loaded again (it would go back to page 1
    # and lose its checked URLs)
    assert download_tab.available_panel._worker_generation == available_load


def test_images_reload_of_a_hidden_download_tab_waits_for_its_show(case_window, qtbot, starts) -> None:
    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]
    evidence_tabs = window.main_tabs.widget(window._evidence_tabs[evidence_id])
    download_tab = evidence_tabs.property("download_tab")
    assert not download_tab.isVisible()
    starts.clear()

    window._refresh_downloaded_images(evidence_id)
    qtbot.wait(100)
    assert starts == []
    assert download_tab._images_stale and not download_tab._data_stale

    _show_download_tab(window, evidence_id)
    qtbot.wait(QUIET_MS)
    # First show of the tab: its counts, the Available list (the shown
    # panel), and the Images list that was waiting
    assert sorted(name for name, _ in starts) == [
        "AvailableUrlsWorker", "DownloadsListWorker", "TabCountsWorker",
    ]
    assert not download_tab._images_stale
    assert download_tab.files_panel._worker is None


def test_closed_case_starts_no_download_worker(case_window, qtbot, starts) -> None:
    """Every panel of the Download tab was shown, then all evidence tabs shut down."""
    window = case_window
    evidence_id = window.case_fixture.evidence_ids[0]

    download_tab = _show_download_tab(window, evidence_id)
    for index in range(download_tab.subtabs.count()):
        download_tab.subtabs.setCurrentIndex(index)
        _settle()
    assert {name for name, _ in starts} >= {"AvailableUrlsWorker", "DownloadsListWorker"}

    window._shutdown_all_evidence_tabs()
    starts.clear()
    qtbot.wait(QUIET_MS)
    assert starts == []
