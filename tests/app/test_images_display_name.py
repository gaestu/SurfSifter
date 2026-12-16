"""The name shown in the Images tab (issue #158).

``iter_images`` gives every row the name shown (``display_name``), the first
path on the file system (``fs_path``, by partition and path) and the number
of paths (``fs_path_count``). The Grid and the Table show the name shown;
the Table sorts by it in the query, over every page; the export of selected
images names a copy by it.
"""
from __future__ import annotations

import csv
import itertools
from typing import Any, Dict, Iterator, List

import pytest
from PySide6.QtCore import Qt

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.images.models import ImageClustersModel, ImagesListModel, ImagesTableModel
from app.features.images.models.image_rows import display_name, export_name, first_path_text, time_text
from core.database.helpers.images import insert_image_with_discovery

FS_PATH = "Users/alice/Pictures/holiday_2019.jpg"
CARVER = (
    {"rel_path": "foremost/jpg/00123456.jpg", "filename": "00123456.jpg"},
    {"discovered_by": "foremost_carver", "run_id": "r-carver",
     "carved_offset_bytes": 123456 * 512, "carved_tool_output": "jpg/00123456.jpg"},
)
FILE_SYSTEM = (
    {"rel_path": FS_PATH, "filename": "holiday_2019.jpg"},
    {"discovered_by": "filesystem_images", "run_id": "r-fs", "fs_path": FS_PATH, "partition_index": 2},
)
SECOND_PATH = (
    {"rel_path": "Backup/IMG_7.jpg", "filename": "IMG_7.jpg"},
    {"discovered_by": "filesystem_images", "run_id": "r-fs2", "fs_path": "Backup/IMG_7.jpg", "partition_index": 1},
)
CACHE = (
    {"rel_path": "cache_simple/carved/abababababababab.jpg", "filename": "abababababababab.jpg"},
    {"discovered_by": "cache_simple", "run_id": "r-cache",
     "cache_url": "https://cdn.example.com/img/IMG_0042.jpg?w=800", "cache_key": "k"},
)


def _ingest(conn, evidence_id: int, sha: str, finds, ts: str = "2025-01-01T00:00:00Z") -> int:
    image_id = None
    for image_data, discovery_data in finds:
        image_id, _ = insert_image_with_discovery(
            conn, evidence_id, {**image_data, "sha256": sha, "size_bytes": 10, "ts_utc": ts}, dict(discovery_data),
        )
    return image_id


@pytest.fixture
def data(case_context, evidence_db) -> Iterator[CaseDataAccess]:
    evidence_db.commit()
    access = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    yield access
    access.close()
    discard_case_stats_cache(case_context.case_db_path)


def _rows(data: CaseDataAccess, evidence_id: int, **kwargs: Any) -> List[Dict[str, Any]]:
    return data.iter_images(evidence_id, limit=1000, **kwargs)


# ---------------------------------------------------------------------------
# iter_images
# ---------------------------------------------------------------------------

def test_the_three_orders_of_the_issue_give_the_same_row(case_context, evidence_db):
    ev = case_context.evidence_id
    for number, order in enumerate(itertools.permutations((CARVER, FILE_SYSTEM, CACHE))):
        _ingest(evidence_db, ev, f"{number:064x}", order)
    evidence_db.commit()
    access = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    try:
        rows = _rows(access, ev)
    finally:
        access.close()
        discard_case_stats_cache(case_context.case_db_path)

    assert len(rows) == 6
    assert {(row["display_name"], row["fs_path"], row["fs_path_count"]) for row in rows} == {
        ("holiday_2019.jpg", FS_PATH, 1)
    }
    # The copy keeps the name of the first ingestion
    assert {row["filename"] for row in rows} == {"00123456.jpg", "holiday_2019.jpg", "abababababababab.jpg"}


def test_several_paths_first_by_partition_and_path_and_their_number(case_context, evidence_db, data):
    ev = case_context.evidence_id
    _ingest(evidence_db, ev, "a" * 64, (CACHE, FILE_SYSTEM, SECOND_PATH))
    evidence_db.commit()

    [row] = _rows(data, ev)

    # Partition 1 before partition 2
    assert (row["display_name"], row["fs_path"], row["fs_path_count"]) == ("IMG_7.jpg", "Backup/IMG_7.jpg", 2)
    assert first_path_text(row) == "Backup/IMG_7.jpg (+1 more)"


def _named(conn, evidence_id: int, names: List[str]) -> Dict[str, int]:
    ids = {}
    for number, name in enumerate(names):
        # The time of a picture is the modified time of its file (#193):
        # 2025-01-01, -02 or -03
        ids[name] = _ingest(conn, evidence_id, f"{number + 50:064x}", [(
            {"rel_path": f"carved/{number:08d}.jpg", "filename": f"{number:08d}.jpg"},
            {"discovered_by": "filesystem_images", "run_id": "r", "fs_path": f"p{number}/{name}",
             "fs_mtime_epoch": 1735689600 + (number % 3) * 86400},
        )], ts=f"2025-01-{number % 3 + 1:02d}T00:00:00Z")
    conn.commit()
    return ids


NAMES = ["b.jpg", "A.jpg", "c.jpg", "a.jpg", "B.jpg", "same.jpg", "same.jpg", "Z.jpg"]


def test_sort_by_name_is_done_over_every_page(case_context, evidence_db, data):
    ev = case_context.evidence_id
    ids = _named(evidence_db, ev, NAMES)
    same_ids = sorted(
        row["id"] for row in _rows(data, ev) if row["display_name"] == "same.jpg"
    )

    pages = [data.iter_images(ev, limit=3, offset=offset, order_by="name") for offset in (0, 3, 6)]
    names = [row["display_name"] for page in pages for row in page]
    page_ids = [row["id"] for page in pages for row in page]

    # The letter case of A-Z is ignored first, then the exact text decides;
    # equal names by image id
    assert names == ["A.jpg", "a.jpg", "B.jpg", "b.jpg", "c.jpg", "same.jpg", "same.jpg", "Z.jpg"]
    assert len(set(page_ids)) == len(NAMES)  # no row on two pages
    assert [i for i, name in zip(page_ids, names) if name == "same.jpg"] == same_ids
    assert set(page_ids) == set(ids.values()) | set(same_ids)

    descending = [row["display_name"] for row in data.iter_images(ev, limit=100, order_by="name", descending=True)]
    assert [name.lower() for name in descending] == sorted((name.lower() for name in NAMES), reverse=True)


def test_sort_is_stable_between_calls(case_context, evidence_db, data):
    ev = case_context.evidence_id
    _named(evidence_db, ev, NAMES)
    for order_by in ("name", "size", "sources", "path", "timestamp", "md5", None):
        first = [row["id"] for row in data.iter_images(ev, limit=100, order_by=order_by)]
        second = [row["id"] for row in data.iter_images(ev, limit=100, order_by=order_by)]
        paged = [row["id"] for offset in range(0, 8, 3) for row in data.iter_images(ev, limit=3, offset=offset, order_by=order_by)]
        assert first == second == paged, order_by


def test_unknown_order_is_refused(case_context, data):
    with pytest.raises(ValueError):
        data.iter_images(case_context.evidence_id, order_by="filename; DROP TABLE images")


def test_default_order_is_newest_first(case_context, evidence_db, data):
    ev = case_context.evidence_id
    _named(evidence_db, ev, NAMES)

    rows = _rows(data, ev)

    keys = [(row["ts_utc"], -row["id"]) for row in rows]
    assert keys == sorted(keys, reverse=True)
    assert {row["ts_utc"] for row in rows} == {
        "2025-01-01T00:00:00+00:00", "2025-01-02T00:00:00+00:00", "2025-01-03T00:00:00+00:00",
    }


def test_find_similar_gives_the_name_shown(case_context, evidence_db, data):
    ev = case_context.evidence_id
    image_id = _ingest(evidence_db, ev, "c" * 64, (CARVER, FILE_SYSTEM))
    evidence_db.execute("UPDATE images SET phash = 'ffffffffffffffff' WHERE id = ?", (image_id,))
    evidence_db.commit()

    [match] = data.find_similar_images(ev, "ffffffffffffffff", threshold=0)

    assert (match["filename"], match["display_name"]) == ("00123456.jpg", "holiday_2019.jpg")


# ---------------------------------------------------------------------------
# Grid and Table
# ---------------------------------------------------------------------------

def test_grid_and_table_show_the_name_shown(case_context, evidence_db, data):
    ev = case_context.evidence_id
    _ingest(evidence_db, ev, "d" * 64, (CARVER, CACHE, FILE_SYSTEM, SECOND_PATH))
    evidence_db.commit()
    grid = ImagesListModel(data)
    table = ImagesTableModel(data)
    grid.set_evidence(ev)
    table.set_evidence(ev)

    tooltip = grid.data(grid.index(0, 0), Qt.ToolTipRole)
    assert tooltip.splitlines()[0] == "IMG_7.jpg"
    assert "Backup/IMG_7.jpg (+1 more)" in tooltip

    def cell(column: int, role=Qt.DisplayRole):
        return table.data(table.index(0, column), role)

    assert cell(ImagesTableModel.COL_FILENAME) == "IMG_7.jpg"
    assert cell(ImagesTableModel.COL_FILENAME, Qt.ToolTipRole) == "IMG_7.jpg\nCopy in the case folder: 00123456.jpg"
    assert cell(ImagesTableModel.COL_PATH) == "Backup/IMG_7.jpg (+1 more)"


def test_table_sort_goes_over_every_page_and_starts_at_the_first(case_context, evidence_db, data):
    ev = case_context.evidence_id
    _named(evidence_db, ev, NAMES)
    table = ImagesTableModel(data, page_size=3)
    table.set_evidence(ev)
    table.page_down()
    assert table.page == 1

    table.sort(ImagesTableModel.COL_FILENAME, Qt.AscendingOrder)

    assert table.page == 0
    first_page = [row["display_name"].lower() for row in table._rows]
    assert first_page == ["a.jpg", "a.jpg", "b.jpg"]
    table.page_down()
    assert [row["display_name"].lower() for row in table._rows] == ["b.jpg", "c.jpg", "same.jpg"]

    table.sort(ImagesTableModel.COL_FILENAME, Qt.DescendingOrder)
    assert [row["display_name"].lower() for row in table._rows] == ["z.jpg", "same.jpg", "same.jpg"]


def test_table_sort_by_thumbnail_does_nothing(case_context, evidence_db, data):
    ev = case_context.evidence_id
    _named(evidence_db, ev, NAMES)
    table = ImagesTableModel(data)
    table.set_evidence(ev)
    before = [row["id"] for row in table._rows]

    table.sort(ImagesTableModel.COL_THUMB, Qt.DescendingOrder)  # what Qt calls when sorting is enabled

    assert [row["id"] for row in table._rows] == before


def test_cluster_csv_names_an_image_by_the_name_shown(case_context, evidence_db, data, tmp_path):
    ev = case_context.evidence_id
    first = _ingest(evidence_db, ev, "e" * 64, (CARVER, FILE_SYSTEM))
    second = _ingest(evidence_db, ev, "f" * 64, (CACHE,))
    for image_id in (first, second):
        evidence_db.execute("UPDATE images SET phash = 'ffffffffffffffff' WHERE id = ?", (image_id,))
    evidence_db.commit()
    clusters = ImageClustersModel(data)
    clusters.set_evidence(ev)
    output = tmp_path / "clusters.csv"

    clusters.export_to_csv(output)

    with output.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    # The rel_path column still names the copy in the case folder
    assert {(row["filename"], row["rel_path"]) for row in rows} == {
        ("holiday_2019.jpg", "foremost/jpg/00123456.jpg"),
        ("IMG_0042.jpg", "cache_simple/carved/abababababababab.jpg"),
    }


# ---------------------------------------------------------------------------
# Texts of a row
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "shown, copy, expected",
    [
        ("holiday_2019.jpg", "00123456.jpg", "holiday_2019.jpg"),
        # A name without an extension gets the extension of the copy
        ("ABC123", "abababab.jpg", "ABC123.jpg"),
        ("ABC123", "abababab", "ABC123"),
        # A name whose extension is not a picture extension gets the extension of the copy
        ("photo.php", "abababab.jpg", "photo.php.jpg"),
        ("evil.url", "abababab.gif", "evil.url.gif"),
        ("page.hta", "abababab.png", "page.hta.png"),
        ("evil.js", "abababab.gif", "evil.js.gif"),
        ("desktop.ini", "abababab.ico", "desktop.ini.ico"),
        ("x.jpg;v=2", "abababab.jpg", "x.jpg;v=2.jpg"),
        ("drawing.svg", "abababab.png", "drawing.svg.png"),
        # The extension of the copy is kept as it is, ignoring case
        ("IMG_0001.JPG", "00123456.jpg", "IMG_0001.JPG"),
        ("logo.svg", "abababab.svg", "logo.svg"),
        # A picture extension other than that of the copy is kept
        ("scan.png", "00123456.jpg", "scan.png"),
        ("IMG_0002.HEIC", "00123456.jpg", "IMG_0002.HEIC"),
        # A copy without an extension: its name replaces a name with another extension
        ("evil.url", "abababab", "abababab"),
        ("scan.png", "abababab", "scan.png"),
    ],
)
def test_export_name(shown, copy, expected):
    assert export_name({"display_name": shown, "filename": copy}) == expected


def test_export_name_without_name_shown_is_the_name_of_the_copy():
    assert export_name({"filename": "00123456.jpg"}) == "00123456.jpg"


def test_row_texts_without_name_or_path():
    assert display_name({}) == ""
    assert first_path_text({"fs_path": None, "fs_path_count": 0}) == ""
    assert first_path_text({"fs_path": "a/b.jpg", "fs_path_count": 1}) == "a/b.jpg"


# ---------------------------------------------------------------------------
# The time of a picture with its kind (#193)
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "row, expected",
    [
        ({"ts_utc": "2024-03-01T10:00:00+00:00", "ts_kind": "cache_entry"},
         "2024-03-01T10:00:00+00:00 (Cache entry time)"),
        ({"ts_utc": "2020-01-01T00:00:00.500+00:00", "ts_kind": "file_modified"},
         "2020-01-01T00:00:00.500+00:00 (File modified time)"),
        # A database without finds: the stored time, of no known kind
        ({"ts_utc": "2024-03-01T10:00:00+00:00", "ts_kind": None}, "2024-03-01T10:00:00+00:00"),
        ({"ts_utc": "2024-03-01T10:00:00+00:00"}, "2024-03-01T10:00:00+00:00"),
        ({"ts_utc": "2024-03-01T10:00:00+00:00", "ts_kind": "other"}, "2024-03-01T10:00:00+00:00"),
        ({"ts_utc": None, "ts_kind": None}, ""),
        ({"ts_utc": "", "ts_kind": "cache_entry"}, ""),
        ({}, ""),
    ],
    ids=["cache_entry", "file_modified", "no_kind", "kind_missing", "unknown_kind", "none", "empty", "empty_row"],
)
def test_time_text(row, expected):
    assert time_text(row) == expected


def test_table_shows_the_time_with_its_kind(case_context, evidence_db, data):
    """Newest first: the time of the cache entry, the modified time of the
    file, then the carved picture without a time ("—")."""
    ev = case_context.evidence_id
    cache = (CACHE[0], {**CACHE[1], "cache_response_time": "2024-03-01T10:00:00+00:00"})
    file_system = (FILE_SYSTEM[0], {**FILE_SYSTEM[1], "fs_mtime_epoch": 1577836800.25})
    _ingest(evidence_db, ev, "a" * 64, (CARVER, cache), ts=None)
    _ingest(evidence_db, ev, "b" * 64, (file_system,), ts=None)
    # The stored time stamp of a carved picture is not read
    _ingest(evidence_db, ev, "c" * 64, (CARVER,), ts="2030-01-01T00:00:00Z")
    evidence_db.commit()
    table = ImagesTableModel(data)
    table.set_evidence(ev)

    assert [
        table.data(table.index(row, ImagesTableModel.COL_TIMESTAMP), Qt.DisplayRole)
        for row in range(table.rowCount())
    ] == [
        "2024-03-01T10:00:00+00:00 (Cache entry time)",
        "2020-01-01T00:00:00.250+00:00 (File modified time)",
        "\u2014",
    ]
