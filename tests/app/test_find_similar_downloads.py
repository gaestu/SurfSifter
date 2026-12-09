"""Find Similar of the Download tab, data layer (issue #165).

``CaseDataAccess.find_similar_downloads`` compares every other completed
image download of the evidence with the selected one: no limit of 10,000,
and a download with the same hash is a match with distance 0. The log
lines are the ones the panel wrote before (moved here from
``tests/gui/app/test_log_boxes_one_record.py``): one line for a selected
download whose hash is not valid, one line with the number of stored hashes
that are not, and no hash text in either.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Dict, Iterable, Optional, Tuple

import pytest

from app.data import CaseDataAccess, discard_case_stats_cache
from core.database import DatabaseManager, init_db

EV = 1
LABEL = "EV-165D"
ONES = "ffffffffffffffff"
ZEROS = "0000000000000000"
# The module logger of app/data/_downloads.py
LOGGER_NAME = "surfsifter.app.data._downloads"


@pytest.fixture
def downloads_case(tmp_path: Path):
    """A case with one evidence database; ``add`` inserts downloads and returns their ids by file name."""
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db = case_dir / "DOWNSIM_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_165D", "Find Similar downloads", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, LABEL, "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db)
    manager = DatabaseManager(case_dir, case_db_path=case_db, enable_split=True)
    conn = manager.get_evidence_conn(EV, label=LABEL)

    def add(rows: Iterable[Tuple[str, Optional[str]]], file_type: str = "image",
            status: str = "completed", queued: str = "2025-01-01T00:00:00Z") -> Dict[str, int]:
        ids: Dict[str, int] = {}
        with conn:
            for filename, phash in rows:
                ids[filename] = conn.execute(
                    "INSERT INTO downloads (evidence_id, url, domain, file_type, file_extension, status, "
                    "dest_path, filename, phash, queued_at_utc) VALUES (?, ?, 'example.com', ?, 'jpg', ?, ?, ?, ?, ?)",
                    (EV, f"https://example.com/{filename}", file_type, status,
                     f"evidences/ev/_downloads/{filename}", filename, phash, queued),
                ).lastrowid
        return ids

    data = CaseDataAccess(case_dir, case_db)
    yield data, add
    data.close()
    manager.close_all()
    discard_case_stats_cache(case_db)


def _found(search) -> list:
    return [(record["filename"], record["hamming_distance"]) for record in search.matches]


def test_exact_copies_are_matches_with_distance_0(downloads_case) -> None:
    data, add = downloads_case
    ids = add([("selected.jpg", ONES), ("copy_b.jpg", ONES), ("near.jpg", "fffffffffffffff0"),
               ("copy_a.jpg", ONES), ("far.jpg", ZEROS), ("no_hash.jpg", None), ("empty_hash.jpg", "")])

    search = data.find_similar_downloads(EV, ids["selected.jpg"], threshold=10)

    assert search.reference == {
        "id": ids["selected.jpg"], "filename": "selected.jpg", "url": "https://example.com/selected.jpg",
        "dest_path": "evidences/ev/_downloads/selected.jpg", "phash": ONES,
    }
    # Nearest first, equal distances by id; the selected download is not a match
    assert _found(search) == [("copy_b.jpg", 0), ("copy_a.jpg", 0), ("near.jpg", 4)]
    assert (search.compared, search.not_valid, search.without_phash) == (4, 0, 2)


def test_more_than_10000_downloads_are_compared(downloads_case) -> None:
    """The panel read at most 10,000 downloads, newest first: the oldest were not compared."""
    data, add = downloads_case
    ids = add([("selected.jpg", ONES)], queued="2025-06-01T00:00:00Z")
    add(((f"filler_{number:05d}.jpg", ZEROS) for number in range(10_000)), queued="2025-05-01T00:00:00Z")
    add([("oldest_copy.jpg", ONES)], queued="2020-01-01T00:00:00Z")

    search = data.find_similar_downloads(EV, ids["selected.jpg"], threshold=10)

    assert _found(search) == [("oldest_copy.jpg", 0)]
    assert search.compared == 10_001


def test_only_completed_image_downloads_are_compared(downloads_case) -> None:
    """The ones the Images subtab of the Download tab lists."""
    data, add = downloads_case
    ids = add([("selected.jpg", ONES), ("listed.jpg", ONES)])
    add([("failed.jpg", ONES), ("failed_no_hash.jpg", None)], status="failed")
    add([("video.mp4", ONES)], file_type="video")

    search = data.find_similar_downloads(EV, ids["selected.jpg"], threshold=10)

    assert _found(search) == [("listed.jpg", 0)]
    assert (search.compared, search.without_phash) == (1, 0)


def test_an_unknown_download_gives_none(downloads_case) -> None:
    data, add = downloads_case
    add([("selected.jpg", ONES)])
    assert data.find_similar_downloads(EV, 999_999, threshold=10) is None


def test_a_selected_download_without_a_valid_hash_is_logged_once(downloads_case, caplog) -> None:
    data, add = downloads_case
    ids = add([("selected.jpg", "zz\nforged"), ("other.jpg", ONES)])

    with caplog.at_level(logging.DEBUG):
        search = data.find_similar_downloads(EV, ids["selected.jpg"], threshold=10)

    assert search.matches == [] and search.compared == 0
    assert not any("forged" in record.getMessage() for record in caplog.records)
    assert [record.getMessage() for record in caplog.records if record.name == LOGGER_NAME] == [
        "Find Similar: the perceptual hash of the selected image is not 16 hex digits"
    ]


def test_hashes_that_are_not_valid_are_counted_in_one_line(downloads_case, caplog) -> None:
    """One line with a count; the panel once wrote a line per pair with the hash text."""
    data, add = downloads_case
    ids = add([
        ("selected.jpg", ONES),
        ("a.jpg", "fffffffffffffffe"),
        ("b.jpg", "zz\n2026-12-06T10:00:00Z INFO forged"),
        ("c.jpg", "ffff"),
        ("d.jpg", None),
        ("e.jpg", ONES),
    ])

    with caplog.at_level(logging.DEBUG):
        search = data.find_similar_downloads(EV, ids["selected.jpg"], threshold=10)

    assert not any("forged" in record.getMessage() for record in caplog.records)
    assert [record.getMessage() for record in caplog.records if record.name == LOGGER_NAME] == [
        "Find Similar: 2 downloaded images have a perceptual hash that is not 16 hex digits"
    ]
    assert _found(search) == [("e.jpg", 0), ("a.jpg", 1)]
    assert (search.compared, search.not_valid, search.without_phash) == (2, 2, 1)
