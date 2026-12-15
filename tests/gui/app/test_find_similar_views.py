"""Find Similar and Export Selected take the selection of the view shown (issue #165).

Images tab: the reference picture of **Find Similar** was set only by a
selection in the Grid, and **Export Selected** took only the selection of
the Grid, whichever view was shown. Now both take the selection of the
Grid, the Table or the members of a cluster, and are off without one.

Download tab: Find Similar compared with at most 10,000 downloads, left out
every download with the same hash as the selected one, and listed the first
10 results in a message box. Now it compares all completed image downloads,
lists exact copies with distance 0, and opens the dialog of the Images tab.
"""
from __future__ import annotations

import gc
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, QItemSelectionModel
from PySide6.QtWidgets import QMessageBox

import app.features.images.tab as tab_module
from app.common.dialogs import similar_images
from app.common.dialogs.similar_images import SimilarImagesDialog
from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.downloads.subtab_images import DownloadedImagesPanel
from app.features.images.tab import ImagesTab
from core.database import DatabaseManager, init_db

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000
EV = 1
LABEL = "EV-165"
ONES = "ffffffffffffffff"
ZEROS = "0000000000000000"

# File name, perceptual hash, paths on the file system (in the order stored)
IMAGES: List[Tuple[str, Optional[str], List[str]]] = [
    ("anchor.jpg", ONES, ["Users/alice/anchor.jpg", "Backup/anchor.jpg"]),
    ("anchor_copy.png", ONES, ["Users/alice/anchor_copy.png"]),
    ("near_anchor.jpg", "fffffffffffffffe", ["Users/alice/near_anchor.jpg"]),
    ("zero.jpg", ZEROS, ["Users/bob/zero.jpg"]),
    ("zero_copy.jpg", ZEROS, ["Users/bob/zero_copy.jpg"]),
    ("near_zero.jpg", "0000000000000003", ["Users/bob/near_zero.jpg"]),
    ("no_hash.jpg", None, ["Users/bob/no_hash.jpg"]),
]


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


def _new_case(tmp_path: Path) -> Tuple[Path, Path, DatabaseManager]:
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db_path = case_dir / "VIEWS165_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db_path)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_165", "Find Similar views", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, LABEL, "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db_path)
    return case_dir, case_db_path, DatabaseManager(case_dir, case_db_path=case_db_path, enable_split=True)


@pytest.fixture
def images_case(tmp_path: Path):
    case_dir, case_db_path, manager = _new_case(tmp_path)
    conn = manager.get_evidence_conn(EV, label=LABEL)
    with conn:
        for index, (filename, phash, paths) in enumerate(IMAGES):
            image_id = conn.execute(
                "INSERT INTO images (evidence_id, rel_path, filename, md5, sha256, phash, "
                "first_discovered_by, ts_utc, size_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (EV, f"images/{index}.jpg", filename, f"{index:032x}", f"{index:064x}", phash,
                 "filesystem_images", f"2025-01-{28 - index:02d}T00:00:00Z", 5000),
            ).lastrowid
            for path in paths:
                conn.execute(
                    "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id, fs_path, "
                    "partition_index) VALUES (?, ?, 'filesystem_images', 'run-1', ?, 1)",
                    (EV, image_id, path),
                )
    manager.close_all()
    data = CaseDataAccess(case_dir, case_db_path)
    yield data, case_dir
    data.close()
    discard_case_stats_cache(case_db_path)


@pytest.fixture
def tab(qtbot, images_case):
    data, case_dir = images_case
    tab = ImagesTab(data, case_dir)
    tab.set_evidence(EV, defer_load=True)
    tab._perform_deferred_load()
    qtbot.waitUntil(lambda: tab.source_combo.isEnabled() and tab.hash_match_combo.isEnabled(), timeout=TIMEOUT_MS)
    assert tab._filter_worker is not None and tab._filter_worker.wait(TIMEOUT_MS)
    qtbot.waitUntil(lambda: tab.model.rowCount() == len(IMAGES) and tab.table_model.rowCount() == len(IMAGES),
                    timeout=TIMEOUT_MS)
    yield tab
    # The workers are stopped here, in the GUI thread, before the next test
    tab.shutdown()
    tab.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)
    gc.collect()


@pytest.fixture
def opened(monkeypatch):
    """The Similar Images dialogs that were opened, without blocking in exec(); no message box."""
    dialogs: List[SimilarImagesDialog] = []
    monkeypatch.setattr(similar_images.SimilarImagesDialog, "exec", lambda dialog: dialogs.append(dialog) or 0)

    def unexpected_box(*args, **kwargs):  # noqa: ANN002, ANN003
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))
    return dialogs


@pytest.fixture
def exported(monkeypatch) -> List[List[str]]:
    """The names of the copies of each Export Selected, without a folder dialog or a copy."""
    calls: List[List[str]] = []
    monkeypatch.setattr(tab_module.QFileDialog, "getExistingDirectory", staticmethod(lambda *args, **kwargs: "/dev/null"))
    monkeypatch.setattr(tab_module, "export_files", lambda items, folder: calls.append([item.name for item in items]))
    monkeypatch.setattr(tab_module, "show_export_result", lambda *args, **kwargs: None)
    return calls


@pytest.fixture
def exported_files(monkeypatch) -> List[List[Tuple[Optional[Path], str]]]:
    """The file in the case folder and the name of each copy, per Export Selected."""
    calls: List[List[Tuple[Optional[Path], str]]] = []
    monkeypatch.setattr(tab_module.QFileDialog, "getExistingDirectory", staticmethod(lambda *args, **kwargs: "/dev/null"))
    monkeypatch.setattr(
        tab_module, "export_files", lambda items, folder: calls.append([(item.source, item.name) for item in items])
    )
    monkeypatch.setattr(tab_module, "show_export_result", lambda *args, **kwargs: None)
    return calls


@pytest.fixture
def carved_earlier(images_case) -> str:
    """near_anchor.jpg also found by a carver, with an earlier time of discovery.

    ``images.first_discovered_by`` stays filesystem_images (the extractor that
    stored the copy ``rel_path`` names); the view v_image_sources gives the
    carver as its first source.
    """
    data, _case_dir = images_case
    conn = data.db_manager.get_evidence_conn(EV, label=LABEL)
    with conn:
        image_id = conn.execute("SELECT id FROM images WHERE filename = 'near_anchor.jpg'").fetchone()[0]
        conn.execute(
            "INSERT INTO image_discoveries (evidence_id, image_id, discovered_by, run_id, discovered_at, "
            "carved_offset_bytes, carved_tool_output) VALUES (?, ?, 'foremost_carver', 'run-0', "
            "'2000-01-01 00:00:00', 4096, 'jpg/00000008.jpg')",
            (EV, image_id),
        )
        first = conn.execute(
            "SELECT first_discovered_by FROM v_image_sources WHERE image_id = ?", (image_id,)
        ).fetchone()[0]
    assert first == "foremost_carver"
    return "near_anchor.jpg"


def _row_of(model, filename: str) -> int:
    return next(row for row in range(model.rowCount()) if model.get_row(model.index(row, 0))["filename"] == filename)


def _show(tab: ImagesTab, view: str) -> None:
    tab.view_tabs.setCurrentIndex({"grid": 0, "clusters": 1, "table": 2}[view])
    _settle()


def _select_in_grid(tab: ImagesTab, filename: str) -> None:
    tab.list_view.setCurrentIndex(tab.model.index(_row_of(tab.model, filename), 0))
    _settle()


def _select_in_table(tab: ImagesTab, *filenames: str) -> None:
    selection = tab.table_view.selectionModel()
    for number, filename in enumerate(filenames):
        index = tab.table_model.index(_row_of(tab.table_model, filename), 1)
        command = QItemSelectionModel.Rows | (
            QItemSelectionModel.ClearAndSelect if number == 0 else QItemSelectionModel.Select
        )
        selection.setCurrentIndex(index, command)
    _settle()


def _load_clusters(qtbot, tab: ImagesTab) -> None:
    _show(tab, "clusters")
    worker = tab._cluster_worker
    assert worker is not None and worker.wait(TIMEOUT_MS)
    qtbot.waitUntil(lambda: tab.cluster_model.rowCount() == 2, timeout=TIMEOUT_MS)


def _open_cluster_of(tab: ImagesTab, filename: str) -> None:
    for row in range(tab.cluster_model.rowCount()):
        index = tab.cluster_model.index(row, 0)
        if any(member["filename"] == filename for member in tab.cluster_model.get_cluster(index)["members"]):
            tab._on_cluster_clicked(index)
            _settle()
            return
    raise AssertionError(f"no cluster holds {filename}")


def _select_member(tab: ImagesTab, filename: str) -> None:
    model = tab.cluster_members_model
    tab.cluster_members_view.setCurrentIndex(model.index(_row_of(model, filename), 0))
    _settle()


def _result(dialog: SimilarImagesDialog) -> List[Tuple[str, str]]:
    table = dialog.table
    return [(table.item(row, 0).text(), table.item(row, 1).text()) for row in range(table.rowCount())]


# ---------------------------------------------------------------------------
# Images tab
# ---------------------------------------------------------------------------


def test_find_similar_from_the_grid_names_the_reference_picture(tab, opened) -> None:
    _select_in_grid(tab, "anchor.jpg")
    assert tab.similar_button.isEnabled()

    tab.similar_button.click()

    [dialog] = opened
    # Name shown, first path with the number of further paths, hash
    assert [field.text() for field in dialog.reference_fields] == ["anchor.jpg", "Backup/anchor.jpg (+1 more)", ONES]
    assert dialog.header_label.text() == "Found 2 similar image(s) (threshold: 10 bits):"
    # The exact copy with distance 0; the reference itself is not a row
    assert _result(dialog) == [("anchor_copy.png", "0"), ("near_anchor.jpg", "1")]
    # Every other image of the evidence with a hash was compared
    assert dialog.count_label.text() == (
        "Compared with 5 other images of this evidence. Not compared: 1 without a perceptual hash."
    )
    assert dialog.list_text().splitlines()[:5] == [
        "Reference image:\tanchor.jpg",
        "Original Path:\tBackup/anchor.jpg (+1 more)",
        f"Perceptual hash:\t{ONES}",
        "Compared with 5 other images of this evidence. Not compared: 1 without a perceptual hash.",
        "Found 2 similar image(s) (threshold: 10 bits):",
    ]


def test_find_similar_from_the_table_searches_the_picture_selected_there(tab, opened) -> None:
    """Not the picture that was selected last in the Grid."""
    _select_in_grid(tab, "anchor.jpg")
    _show(tab, "table")
    _select_in_table(tab, "zero.jpg")
    assert tab.similar_button.isEnabled()

    tab.similar_button.click()

    [dialog] = opened
    assert dialog.reference_fields[0].text() == "zero.jpg"
    assert dialog.reference_fields[2].text() == ZEROS
    assert _result(dialog) == [("zero_copy.jpg", "0"), ("near_zero.jpg", "2")]


def test_with_several_rows_selected_the_table_searches_its_current_row(tab, opened) -> None:
    _show(tab, "table")
    _select_in_table(tab, "anchor.jpg", "near_zero.jpg")
    assert tab.table_model.get_row(tab.table_view.currentIndex())["filename"] == "near_zero.jpg"

    tab.similar_button.click()

    [dialog] = opened
    assert dialog.reference_fields[0].text() == "near_zero.jpg"
    assert _result(dialog) == [("zero.jpg", "2"), ("zero_copy.jpg", "2")]


def test_find_similar_from_a_cluster_searches_the_member_selected_there(qtbot, tab, opened) -> None:
    _select_in_grid(tab, "anchor.jpg")
    _load_clusters(qtbot, tab)
    _open_cluster_of(tab, "near_zero.jpg")
    # Nothing selected among the members yet: the Grid selection does not count
    assert not tab.similar_button.isEnabled()
    _select_member(tab, "near_zero.jpg")
    assert tab.similar_button.isEnabled()

    tab.similar_button.click()

    [dialog] = opened
    assert dialog.reference_fields[0].text() == "near_zero.jpg"
    assert dialog.reference_fields[1].text() == "Users/bob/near_zero.jpg"
    assert _result(dialog) == [("zero.jpg", "2"), ("zero_copy.jpg", "2")]


def test_the_buttons_are_off_without_a_selection_in_the_view_shown(tab) -> None:
    assert not tab.similar_button.isEnabled() and not tab.export_button.isEnabled()
    _select_in_grid(tab, "anchor.jpg")
    assert tab.similar_button.isEnabled() and tab.export_button.isEnabled()

    _show(tab, "table")
    assert not tab.similar_button.isEnabled() and not tab.export_button.isEnabled()
    _select_in_table(tab, "zero.jpg")
    assert tab.similar_button.isEnabled() and tab.export_button.isEnabled()

    _show(tab, "grid")
    assert tab.similar_button.isEnabled() and tab.export_button.isEnabled()
    # A reload of the page empties the selection
    tab.model.reload()
    _settle()
    assert not tab.similar_button.isEnabled() and not tab.export_button.isEnabled()


def test_find_similar_is_off_for_a_picture_without_a_hash(tab) -> None:
    _select_in_grid(tab, "anchor.jpg")
    _show(tab, "table")
    _select_in_table(tab, "no_hash.jpg")
    assert not tab.similar_button.isEnabled()
    assert tab.export_button.isEnabled()


def test_export_selected_exports_the_selection_of_the_table(tab, exported) -> None:
    _select_in_grid(tab, "near_anchor.jpg")
    _show(tab, "table")
    _select_in_table(tab, "zero.jpg", "anchor.jpg")

    tab.export_button.click()

    assert len(exported) == 1
    assert sorted(exported[0]) == ["anchor.jpg", "zero.jpg"]
    assert tab.selected_image_ids() == sorted(
        tab.table_model.get_row(tab.table_model.index(_row_of(tab.table_model, name), 0))["id"]
        for name in ("anchor.jpg", "zero.jpg")
    )


def test_export_selected_exports_the_selected_cluster_member(qtbot, tab, exported) -> None:
    _select_in_grid(tab, "anchor.jpg")
    _load_clusters(qtbot, tab)
    # Shown in the Clusters view too, beside Export Clusters CSV
    assert not tab.export_button.isHidden() and not tab.export_clusters_button.isHidden()
    _open_cluster_of(tab, "zero_copy.jpg")
    assert not tab.export_button.isEnabled()
    _select_member(tab, "zero_copy.jpg")

    tab.export_button.click()

    assert exported == [["zero_copy.jpg"]]

    # Back in the Grid, its own selection is exported
    _show(tab, "grid")
    tab.export_button.click()
    assert exported == [["zero_copy.jpg"], ["anchor.jpg"]]


def test_export_selected_takes_the_same_file_in_every_view(qtbot, carved_earlier, tab, exported_files) -> None:
    """The member view resolves the copy by the extractor that stored it, as the Grid and the Table do."""
    _select_in_grid(tab, carved_earlier)
    tab.export_button.click()
    _show(tab, "table")
    _select_in_table(tab, carved_earlier)
    tab.export_button.click()
    _load_clusters(qtbot, tab)
    _open_cluster_of(tab, carved_earlier)
    _select_member(tab, carved_earlier)
    tab.export_button.click()

    assert len(exported_files) == 3
    [grid], [table], [member] = exported_files
    expected = tab.case_data.resolve_image_path("images/2.jpg", evidence_id=EV, discovered_by="filesystem_images")
    assert grid == table == member == (expected, "near_anchor.jpg")


def test_find_similar_is_off_when_ctrl_click_takes_the_current_row_out(tab) -> None:
    """Two rows selected, then the current one taken out: no image to search for, one to export."""
    _show(tab, "table")
    _select_in_table(tab, "anchor.jpg", "zero.jpg")
    assert tab.similar_button.isEnabled() and tab.export_button.isEnabled()
    selection = tab.table_view.selectionModel()
    current = selection.currentIndex()
    # What a Ctrl+click on the current row does: it stays current and is deselected
    selection.setCurrentIndex(current, QItemSelectionModel.Deselect | QItemSelectionModel.Rows)
    _settle()

    assert selection.currentIndex().row() == current.row()
    assert not selection.isRowSelected(current.row(), current.parent())
    assert not tab.similar_button.isEnabled()
    assert tab.export_button.isEnabled()
    assert [row["filename"] for row in tab._selected_rows()] == ["anchor.jpg"]


def test_the_count_line_of_find_similar_names_hashes_that_are_not_valid(tab, opened) -> None:
    data = tab.case_data
    with data._use_evidence_conn(EV), data._connect() as conn:
        conn.execute("UPDATE images SET phash = 'zz' WHERE filename = 'zero_copy.jpg'")
        conn.commit()
    _select_in_grid(tab, "anchor.jpg")

    tab.similar_button.click()

    [dialog] = opened
    assert dialog.count_label.text() == (
        "Compared with 4 other images of this evidence. Not compared: 1 without a perceptual hash, "
        "1 with a perceptual hash that is not valid."
    )


def test_the_count_line_of_clusters_names_hashes_that_are_not_valid(qtbot, tab) -> None:
    data = tab.case_data
    with data._use_evidence_conn(EV), data._connect() as conn:
        conn.execute("UPDATE images SET phash = 'zz' WHERE filename = 'zero_copy.jpg'")
        conn.commit()

    _show(tab, "clusters")
    worker = tab._cluster_worker
    assert worker is not None and worker.wait(TIMEOUT_MS)
    qtbot.waitUntil(lambda: tab.page_label.text() != "Loading clusters...", timeout=TIMEOUT_MS)

    # The image with the hash that is not valid is in no cluster (#192)
    assert tab.page_label.text() == (
        "5 images compared, 1 with a perceptual hash that is not valid (not in a cluster), "
        "1 without a perceptual hash (not in a cluster)"
    )


def test_the_count_line_of_clusters_says_what_was_compared(qtbot, tab) -> None:
    _load_clusters(qtbot, tab)

    assert tab.page_label.text() == "6 images compared, 1 without a perceptual hash (not in a cluster)"


# ---------------------------------------------------------------------------
# Download tab
# ---------------------------------------------------------------------------

# Downloads: file name, perceptual hash, queued at; the selected one first
DOWNLOADS: List[Tuple[str, Optional[str], str]] = [
    ("selected.jpg", ONES, "2025-02-01T00:00:00Z"),
    ("exact_copy.jpg", ONES, "2025-01-31T00:00:00Z"),
    ("<b>near</b>.jpg", "fffffffffffffffe", "2025-01-30T00:00:00Z"),
    ("far.jpg", ZEROS, "2025-01-29T00:00:00Z"),
    ("no_hash.jpg", None, "2025-01-28T00:00:00Z"),
]


def _insert_downloads(conn, rows) -> Dict[str, int]:
    ids: Dict[str, int] = {}
    for filename, phash, queued in rows:
        ids[filename] = conn.execute(
            "INSERT INTO downloads (evidence_id, url, domain, file_type, file_extension, status, dest_path, "
            "filename, phash, queued_at_utc) VALUES (?, ?, 'example.com', 'image', 'jpg', 'completed', ?, ?, ?, ?)",
            (EV, f"https://example.com/{filename}", f"evidences/ev/_downloads/example.com/{filename}",
             filename, phash, queued),
        ).lastrowid
    return ids


@pytest.fixture
def downloads_case(tmp_path: Path):
    case_dir, case_db_path, manager = _new_case(tmp_path)
    conn = manager.get_evidence_conn(EV, label=LABEL)

    def add(rows) -> Dict[str, int]:
        with conn:
            return _insert_downloads(conn, rows)

    data = CaseDataAccess(case_dir, case_db_path)
    yield data, case_dir, add
    data.close()
    manager.close_all()
    discard_case_stats_cache(case_db_path)


@pytest.fixture
def panel(qtbot, downloads_case):
    data, case_dir, _add = downloads_case
    panel = DownloadedImagesPanel(EV, data, case_dir)
    qtbot.addWidget(panel)
    yield panel
    panel.shutdown()


def _check(panel: DownloadedImagesPanel, monkeypatch, data: CaseDataAccess, download_id: int) -> None:
    """The download as the panel holds it when its box is checked."""
    download = data.get_download(EV, download_id)
    monkeypatch.setattr(panel, "_get_selected_downloads", lambda: [download])


def test_find_similar_of_the_download_tab_lists_exact_copies_in_the_dialog(panel, downloads_case, opened, monkeypatch):
    data, _case_dir, add = downloads_case
    ids = add(DOWNLOADS)
    _check(panel, monkeypatch, data, ids["selected.jpg"])

    panel.similar_btn.click()

    [dialog] = opened
    assert dialog.parent() is panel
    assert [field.text() for field in dialog.reference_fields] == [
        "selected.jpg",
        "https://example.com/selected.jpg",
        "evidences/ev/_downloads/example.com/selected.jpg",
        ONES,
    ]
    assert dialog.list_text().splitlines()[1:3] == [
        "URL:\thttps://example.com/selected.jpg",
        "Path:\tevidences/ev/_downloads/example.com/selected.jpg",
    ]
    # The copy with the same hash is listed with distance 0
    assert _result(dialog) == [("exact_copy.jpg", "0"), ("<b>near</b>.jpg", "1")]
    assert dialog.table.item(0, 2).text() == "identical"
    assert dialog.header_label.text() == "Found 2 similar image(s) (threshold: 10 bits):"
    assert dialog.count_label.text() == (
        "Compared with 3 other downloaded images of this evidence. Not compared: 1 without a perceptual hash."
    )


def test_find_similar_of_the_download_tab_compares_more_than_10000_downloads(panel, downloads_case, opened,
                                                                           monkeypatch):
    """The list was read with limit=10000, newest first: the oldest downloads were not compared."""
    data, _case_dir, add = downloads_case
    ids = add([("selected.jpg", ONES, "2025-06-01T00:00:00Z")])
    add((f"filler_{number:05d}.jpg", ZEROS, "2025-05-01T00:00:00Z") for number in range(10_000))
    add([("oldest_near.jpg", "fffffffffffffffe", "2020-01-01T00:00:00Z")])
    _check(panel, monkeypatch, data, ids["selected.jpg"])

    panel.similar_btn.click()

    [dialog] = opened
    assert _result(dialog) == [("oldest_near.jpg", "1")]
    assert dialog.count_label.text() == (
        "Compared with 10,001 other downloaded images of this evidence. Not compared: 0 without a perceptual hash."
    )


def test_no_similar_download_is_a_message_with_the_numbers(panel, downloads_case, monkeypatch):
    data, _case_dir, add = downloads_case
    ids = add([("selected.jpg", ONES, "2025-02-01T00:00:00Z"), ("far.jpg", ZEROS, "2025-01-01T00:00:00Z"),
               ("no_hash.jpg", None, "2025-01-01T00:00:00Z")])
    _check(panel, monkeypatch, data, ids["selected.jpg"])
    boxes: List[Tuple[str, str]] = []
    monkeypatch.setattr(QMessageBox, "information",
                        staticmethod(lambda parent, title, text, *args: boxes.append((title, text))))
    monkeypatch.setattr(similar_images.SimilarImagesDialog, "exec", lambda dialog: pytest.fail("no dialog"))

    panel.similar_btn.click()

    assert boxes == [(
        "No Similar Images",
        "No similar images found (threshold: 10 bits).\n\n"
        "Compared with 1 other downloaded image of this evidence. Not compared: 1 without a perceptual hash.",
    )]
