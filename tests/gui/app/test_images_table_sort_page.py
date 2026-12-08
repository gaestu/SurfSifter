"""Images tab: a header click in the Table shows page 1 in the page label (issue #158).

The Table sorts all images of the filter in the query and goes back to the
first page; the tab updates the page label and scrolls to the top.
"""
from __future__ import annotations

import gc
from pathlib import Path

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, QPoint, Qt

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.images.tab import ImagesTab
from core.database import DatabaseManager, init_db

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000
EV = 1
COUNT = 250


@pytest.fixture
def sort_case(tmp_path: Path):
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "SORTPAGE_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_158", "Images #158 sort", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, "EV-158", "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db_path)

    manager = DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)
    conn = manager.get_evidence_conn(EV, label="EV-158")
    with conn:
        for number in range(COUNT):
            # The copy is named by an offset; the name shown comes from the path,
            # in the opposite order of the timestamps
            image_id = conn.execute(
                "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, first_discovered_by, ts_utc, "
                "size_bytes) VALUES (?, ?, ?, ?, ?, 'foremost_carver', ?, 10)",
                (EV, f"carved/{number:08d}.jpg", f"{number:08d}.jpg", f"{number:032x}", f"{number:064x}",
                 f"2025-01-01T00:{number // 60:02d}:{number % 60:02d}Z"),
            ).lastrowid
            conn.execute(
                "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id, fs_path) "
                "VALUES (?, ?, 'filesystem_images', 'run-1', ?)",
                (EV, image_id, f"Users/a/photo_{COUNT - number:04d}.jpg"),
            )
    manager.close_all()
    data = CaseDataAccess(case_dir, case_db_path)
    yield data, case_dir
    data.close()
    discard_case_stats_cache(case_db_path)


@pytest.fixture
def tab(qtbot, sort_case):
    data, case_dir = sort_case
    images_tab = ImagesTab(data, case_dir)
    qtbot.addWidget(images_tab)
    images_tab.set_evidence(EV, defer_load=True)
    images_tab._perform_deferred_load()
    qtbot.waitUntil(lambda: images_tab.source_combo.isEnabled(), timeout=TIMEOUT_MS)
    yield images_tab
    images_tab.shutdown()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    gc.collect()


def test_header_click_shows_page_one_in_the_label(qtbot, tab, sort_case):
    data, _ = sort_case
    tab.show()
    tab.view_tabs.setCurrentIndex(2)  # Table
    tab.page_size_combo.setCurrentIndex(tab.page_size_combo.findData(100))
    tab.next_button.click()
    tab.next_button.click()
    assert tab.page_label.text() == f"Page 3 of 3 ({COUNT} images)"
    tab.table_view.verticalScrollBar().setValue(tab.table_view.verticalScrollBar().maximum())

    header = tab.table_view.horizontalHeader()
    column = tab.table_model.COL_FILENAME
    qtbot.mouseClick(
        header.viewport(), Qt.LeftButton,
        pos=QPoint(header.sectionViewportPosition(column) + 10, header.height() // 2),
    )

    assert tab.table_model.page == 0
    assert tab.page_label.text() == f"Page 1 of 3 ({COUNT} images)"
    first_by_name = data.iter_images(EV, limit=1, order_by="name")[0]
    assert first_by_name["display_name"] == "photo_0001.jpg"
    assert tab.table_model._rows[0]["id"] == first_by_name["id"]
    assert tab.table_view.verticalScrollBar().value() == 0
