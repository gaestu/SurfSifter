"""Find Similar data layer: every image within the threshold is found (issue #137).

``CaseDataAccess.find_similar_images`` used to compare only images whose
``phash_prefix`` (first 16 bits of the hash as a number) was within a numeric
range of the target's. A range of numbers is not a distance in bits: an image
that differed in one of the first bits was never found. The results here are
checked against a brute-force oracle computed from the inserted hashes.
"""
from __future__ import annotations

import logging
import random
from pathlib import Path
from typing import Dict, Iterable, List, Optional

import pytest

from app.data import CaseDataAccess, discard_case_stats_cache
from core.database import DatabaseManager, init_db, insert_images
from core.logging import LOG_FILE_NAME, configure_logging

EV = 1
OTHER_EV = 2
TARGET = "8f3a5c71d2e4b609"
TARGET_INT = int(TARGET, 16)
# The module logger of app/data/_images.py, below the logger that writes processing.log
LOGGER_NAME = "surfsifter.app.data.images"


@pytest.fixture
def similar_case(tmp_path: Path):
    """A case with one evidence database; ``add`` inserts images by hash and returns their ids."""
    case_dir = tmp_path / "case"
    case_dir.mkdir()
    case_db = case_dir / "SIMILAR_surfsifter.sqlite"
    case_conn = init_db(case_dir, db_path=case_db)
    with case_conn:
        case_conn.execute(
            "INSERT INTO cases (case_id, title, created_at_utc) VALUES (?, ?, ?)",
            ("CASE_137", "Find Similar", "2025-01-01T00:00:00Z"),
        )
        case_conn.execute(
            "INSERT INTO evidences (case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
            (1, "EV-137", "/tmp/test.E01", "2025-01-01T00:00:00Z"),
        )
    case_conn.close()
    discard_case_stats_cache(case_db)

    manager = DatabaseManager(case_dir, case_db_path=case_db, enable_split=True)
    counter = {"next": 0}

    def add(hashes: Iterable[Optional[str]], evidence_id: int = EV) -> List[int]:
        conn = manager.get_evidence_conn(EV, label="EV-137")
        records = []
        for phash in hashes:
            number = counter["next"]
            counter["next"] += 1
            records.append(
                {
                    "rel_path": f"images/{number}.jpg",
                    "filename": f"{number}.jpg",
                    "sha256": f"{number:064x}",
                    "phash": phash,
                    "discovered_by": "test",
                }
            )
        first = conn.execute("SELECT COALESCE(MAX(id), 0) FROM images").fetchone()[0] + 1
        insert_images(conn, evidence_id, records)
        conn.commit()
        return list(range(first, first + len(records)))

    data = CaseDataAccess(case_dir, case_db)
    yield data, add
    data.close()
    manager.close_all()
    discard_case_stats_cache(case_db)


def _flip(value: int, bits: Iterable[int]) -> str:
    for bit in bits:
        value ^= 1 << bit
    return f"{value:016x}"


def _distances(results: List[Dict]) -> Dict[int, int]:
    return {record["id"]: record["hamming_distance"] for record in results}


@pytest.mark.parametrize("threshold", [1, 10, 64])
def test_every_single_bit_flip_is_found(similar_case, threshold) -> None:
    """Each of the 64 bits flipped once: all are found, wherever the bit is."""
    data, add = similar_case
    # Bit 63 (the leftmost) first
    ids = add(_flip(TARGET_INT, [63 - position]) for position in range(64))

    found = data.find_similar_images(EV, TARGET, threshold=threshold)

    assert _distances(found) == {image_id: 1 for image_id in ids}


@pytest.mark.parametrize("threshold", [0, 1, 5, 10, 20])
def test_random_hashes_match_brute_force(similar_case, threshold) -> None:
    """Differing bits at random positions: the result is exactly the brute-force set."""
    data, add = similar_case
    rng = random.Random(137 + threshold)
    hashes = [_flip(TARGET_INT, rng.sample(range(64), rng.randint(0, 22))) for _ in range(600)]
    ids = add(hashes)
    expected = {}
    for image_id, phash in zip(ids, hashes):
        distance = bin(int(phash, 16) ^ TARGET_INT).count("1")
        if distance <= threshold:
            expected[image_id] = distance
    assert expected  # the fixture has matches at every threshold

    found = data.find_similar_images(EV, TARGET, threshold=threshold)

    assert _distances(found) == expected


def test_invalid_stored_hashes_are_not_compared(similar_case, caplog) -> None:
    """Only 16 hex digits are compared; upper case counts, everything else is skipped and counted."""
    data, add = similar_case
    invalid = [
        "zzzz5c71d2e4b609",  # not hex
        TARGET[:15],  # too short
        "0" + TARGET,  # too long, although int(…, 16) gives the same value
        " " + TARGET[1:],  # whitespace
        "0x" + TARGET[2:],  # 0x prefix
        TARGET[:4] + "_" + TARGET[5:],  # separator
    ]
    add(invalid)
    add(["", None])  # no hash: neither compared nor counted
    upper = add([TARGET.upper()])

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        found = data.find_similar_images(EV, TARGET, threshold=64)

    assert _distances(found) == {upper[0]: 0}
    messages = [record.getMessage() for record in caplog.records if record.name == LOGGER_NAME]
    assert messages == [
        f"Find Similar (evidence {EV}): {len(invalid)} stored perceptual hash(es) are not "
        "16 hex digits and were not compared"
    ]


@pytest.fixture
def application_log(tmp_path: Path):
    """configure_logging() into a folder of its own; the "surfsifter" logger is restored afterwards."""
    base = logging.getLogger("surfsifter")
    saved = (list(base.handlers), base.level, base.propagate)
    log_dir = tmp_path / "logs"
    configure_logging(log_dir)
    yield log_dir / LOG_FILE_NAME
    for handler in base.handlers:
        if handler not in saved[0]:
            handler.close()
    base.handlers[:] = saved[0]
    base.setLevel(saved[1])
    base.propagate = saved[2]


def test_skipped_hashes_are_written_to_the_application_log(similar_case, application_log) -> None:
    """The count line reaches processing.log, not only the console."""
    data, add = similar_case
    add(["zzzz5c71d2e4b609", TARGET])

    assert len(data.find_similar_images(EV, TARGET, threshold=10)) == 1

    for handler in logging.getLogger("surfsifter").handlers:
        handler.flush()
    lines = [line for line in application_log.read_text(encoding="utf-8").splitlines() if "Find Similar" in line]
    assert len(lines) == 1
    assert lines[0].endswith(
        f" WARNING {LOGGER_NAME} Find Similar (evidence {EV}): 1 stored perceptual hash(es) are not "
        "16 hex digits and were not compared"
    )


@pytest.mark.parametrize("target", ["zzzz5c71d2e4b609", TARGET[:15], " " + TARGET[1:], ""])
def test_invalid_target_returns_nothing(similar_case, target, caplog) -> None:
    data, add = similar_case
    add([TARGET, _flip(TARGET_INT, [3])])

    with caplog.at_level(logging.WARNING, logger=LOGGER_NAME):
        assert data.find_similar_images(EV, target, threshold=64) == []

    assert [record.getMessage() for record in caplog.records if record.name == LOGGER_NAME] == [
        f"Find Similar (evidence {EV}): the target perceptual hash is not 16 hex digits; no image compared"
    ]


def test_no_target_returns_nothing(similar_case) -> None:
    data, add = similar_case
    add([TARGET])
    assert data.find_similar_images(EV, None, threshold=64) == []


def test_equal_distances_in_id_order(similar_case) -> None:
    """Nearest first; equal distances by image id, not by the hash or its prefix."""
    data, add = similar_case
    # Prefixes 0x0001, 0x0000, 0x0000: the prefix order is not the id order
    one_bit = add(["0001000000000000", "0000000000000001", "0000000000000100"])
    same = add(["0000000000000000"])
    two_bits = add(["8000000000000001", "0000000000000003"])

    found = data.find_similar_images(EV, "0000000000000000", threshold=2)

    assert [record["id"] for record in found] == same + one_bit + two_bits
    assert [record["hamming_distance"] for record in found] == [0, 1, 1, 1, 2, 2]


def test_images_of_another_evidence_are_not_returned(similar_case) -> None:
    data, add = similar_case
    add([TARGET], evidence_id=OTHER_EV)
    own = add([TARGET])

    assert [record["id"] for record in data.find_similar_images(EV, TARGET, threshold=64)] == own


def test_many_matches_return_full_rows(similar_case) -> None:
    """More matches than one query reads at a time: every match with all its columns."""
    data, add = similar_case
    hashes = [TARGET] + [_flip(TARGET_INT, {number % 64, (number * 7 + 1) % 64}) for number in range(1200)]
    ids = add(hashes)

    found = data.find_similar_images(EV, TARGET, threshold=2)

    assert sorted(record["id"] for record in found) == ids
    by_id = {record["id"]: record for record in found}
    for image_id, phash in zip(ids, hashes):
        record = by_id[image_id]
        assert record["phash"] == phash
        assert record["evidence_id"] == EV
        assert record["rel_path"] == f"images/{image_id - 1}.jpg"
        assert record["first_discovered_by"] == "test"
        assert record["filename"] == f"{image_id - 1}.jpg"
        assert record["sha256"] == f"{image_id - 1:064x}"
        assert record["hamming_distance"] == bin(int(phash, 16) ^ TARGET_INT).count("1")
    assert [(r["hamming_distance"], r["id"]) for r in found] == sorted(
        (r["hamming_distance"], r["id"]) for r in found
    )
