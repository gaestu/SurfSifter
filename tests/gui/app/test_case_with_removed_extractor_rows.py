"""A case of an earlier version opens in the tabs (#242).

Foremost Carver, Scalpel and Browser Carver were removed. A case that holds
their rows is shown without an error: the Images tab lists their pictures
and filters by them as a source, the Extraction tab and the Extract & Ingest
dialog list no removed extractor, and Audit -> Statistics shows the
statistics of their runs.
"""
from __future__ import annotations

import gc
from types import SimpleNamespace

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, Qt
from PySide6.QtWidgets import QMessageBox

from app.common.dialogs import ImagePreviewDialog
from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.audit.statistics_subtab import StatisticsSubtab
from app.features.extraction import ExtractionTab
from app.features.extraction.dialogs import ExtractAndIngestDialog
from app.features.images.tab import ImagesTab
from core.database import DatabaseManager
from core.statistics_collector import StatisticsCollector
from extractors.extractor_registry import ExtractorRegistry
from tests.fixtures.removed_extractors_case import EV, LABEL, PICTURES, REMOVED, build

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000


@pytest.fixture
def old_case(tmp_path):
    case = build(tmp_path)
    yield case
    discard_case_stats_cache(case.case_db_path)


@pytest.fixture
def boxes(monkeypatch):
    """Every message box a tab opens; none is expected."""
    shown = []
    for kind in ("information", "warning", "critical", "question"):
        monkeypatch.setattr(
            QMessageBox, kind,
            lambda parent, title, text, *args, _kind=kind, **kwargs: shown.append((_kind, title, text)),
        )
    return shown


def _combo_values(combo):
    return [combo.itemData(index) for index in range(combo.count())]


def test_the_images_tab_shows_and_filters_the_pictures_of_the_removed_carvers(qtbot, old_case, boxes):
    data = CaseDataAccess(old_case.case_dir, old_case.case_db_path)
    tab = ImagesTab(data, old_case.case_dir)
    try:
        tab.set_evidence(EV, defer_load=True)
        tab._perform_deferred_load()
        qtbot.waitUntil(lambda: tab.source_combo.isEnabled() and tab.hash_match_combo.isEnabled(),
                        timeout=TIMEOUT_MS)
        assert tab._filter_worker is not None and tab._filter_worker.wait(TIMEOUT_MS)

        assert sorted(row["id"] for row in tab.model._rows) == sorted(old_case.image_ids.values())
        sources = _combo_values(tab.source_combo)
        assert {"foremost_carver", "scalpel", "swiftbeaver"} <= set(sources)
        labels = {tab.source_combo.itemData(i): tab.source_combo.itemText(i) for i in range(tab.source_combo.count())}
        assert labels["foremost_carver"].startswith("🔨") and labels["scalpel"].startswith("✂️")

        for key, source in (("foremost", "foremost_carver"), ("scalpel", "scalpel")):
            tab.source_combo.setCurrentIndex(sources.index(source))
            qtbot.waitUntil(lambda: [row["id"] for row in tab.model._rows] == [old_case.image_ids[key]],
                            timeout=TIMEOUT_MS)
            assert [row["id"] for row in tab.table_model._rows] == [old_case.image_ids[key]]
        assert boxes == []
    finally:
        tab.shutdown()
        tab.deleteLater()
        QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
        gc.collect()
        data.close()


def test_the_picture_preview_opens_a_picture_of_a_removed_carver(qtbot, old_case, boxes, monkeypatch):
    """The preview is opened as a double-click in the Images tab opens it:
    the carved file is found in the output folder of the removed extractor
    and loaded, and the source is shown with its icon and the offset in the
    image."""
    opened = []
    monkeypatch.setattr(ImagePreviewDialog, "exec", lambda dialog: opened.append(dialog))
    data = CaseDataAccess(old_case.case_dir, old_case.case_db_path)
    tab = ImagesTab(data, old_case.case_dir)
    try:
        tab.set_evidence(EV, defer_load=True)
        rows = {row["id"]: row for row in data.iter_images(EV)}

        for key, icon in (("foremost", "🔨"), ("scalpel", "✂️")):
            extractor, rel_path, offset = PICTURES[key]
            tab._show_image_preview(rows[old_case.image_ids[key]])
            dialog = opened[-1]
            assert dialog.full_image_path == old_case.evidence_dir / extractor / rel_path
            assert dialog.full_image_path.is_file()
            shown = dialog.metadata_display.toPlainText()
            assert f"{icon} {extractor}" in shown, shown
            assert f"{offset:,}" in shown or str(offset) in shown, shown
            # Load Full Size reads the carved file
            assert dialog.load_full_button.isEnabled()
            dialog._load_full_image()
            qtbot.waitUntil(lambda: dialog._full_pixmap is not None, timeout=TIMEOUT_MS)
            assert dialog._loader_thread.wait(TIMEOUT_MS)
            assert (dialog._full_pixmap.width(), dialog._full_pixmap.height()) == (64, 48)
            assert dialog.status_label.text() == "Full image loaded (64×48 pixels)"
        assert len(opened) == 2 and boxes == []
    finally:
        for dialog in opened:
            dialog.close()
        tab.shutdown()
        tab.deleteLater()
        QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
        gc.collect()
        data.close()


def test_the_extraction_tab_shows_the_case_and_lists_no_removed_extractor(qtbot, old_case, boxes):
    manager = DatabaseManager(old_case.case_dir, case_db_path=old_case.case_db_path, enable_split=True)
    tab = ExtractionTab(EV)
    qtbot.addWidget(tab)
    try:
        evidence = {"id": EV, "label": LABEL, "source_path": "/evidence/disk.E01"}
        tab.set_current_case(SimpleNamespace(case_id="CASE_242"), evidence, db_manager=manager)
        tab.show()
        tab.refresh_status(status_rows=True)
        tab._refresh_ui()

        assert tab.isEnabled()
        assert tab._run_status_widgets and set(REMOVED).isdisjoint(tab._run_status_widgets)
        assert all(tab.registry.get(name) is None for name in REMOVED)
        # The runs of a removed extractor are in process_log and asked for by no row
        assert tab._get_run_status_for_extractor("foremost_carver")["extraction"] is not None
        assert boxes == []
    finally:
        tab.shutdown()
        manager.close_all()


def test_extract_and_ingest_offers_no_removed_extractor(qtbot):
    dialog = ExtractAndIngestDialog(ExtractorRegistry().get_all())
    qtbot.addWidget(dialog)

    offered = []
    texts = []
    for index in range(dialog.extractor_list.count()):
        item = dialog.extractor_list.item(index)
        texts.append(item.text())
        extractor = item.data(Qt.UserRole)
        if extractor is not None:
            offered.append(extractor.metadata.name)

    assert {"swiftbeaver", "bulk_extractor", "filesystem_images"} <= set(offered)
    assert set(REMOVED).isdisjoint(offered)
    assert not any(word in text for text in texts for word in ("Foremost", "Scalpel", "Browser Carver"))


def test_audit_statistics_show_the_runs_of_the_removed_extractors(qtbot, old_case):
    manager = DatabaseManager(old_case.case_dir, case_db_path=old_case.case_db_path, enable_split=True)
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(manager)
    try:
        collector.load_evidence_stats(EV, LABEL)
        subtab = StatisticsSubtab(EV, LABEL)
        qtbot.addWidget(subtab)
        subtab.refresh()

        assert [card._name_label.text() for card in subtab._cards] == [
            "Browser Carver", "Foremost Carver", "Scalpel",
        ]
        assert [card._status_label.text() for card in subtab._cards] == ["SUCCESS"] * 3
        assert not subtab._totals_card.isHidden() and subtab._empty_label.isHidden()
    finally:
        StatisticsCollector.reset()
        manager.close_all()
