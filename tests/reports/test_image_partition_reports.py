"""Partitions in the image report modules (issue #122).

Filesystem Images records the partition of every discovery in
``image_discoveries.partition_index``. The Images module and the Image List
appendix say on which partitions an image was found, with the #93 rule: only
when the images shown come from more than one partition. With one partition
the output is the same as without the partition.
"""

from __future__ import annotations

import sqlite3
from typing import Iterable, Optional, Tuple

import pytest

from reports.appendix.image_list.module import AppendixImageListModule
from reports.locales import get_translations
from reports.modules.images.module import ImagesModule
from reports.partitions import fetch_image_partitions, has_partition_column, image_partition_labels

# (discovered_by, partition_index, fs_crtime); fs_crtime is a text column no
# extractor writes, and no report reads it (#193)
Discovery = Tuple[str, Optional[int], Optional[str]]

PARTITION_DIV = 'class="image-partition"'
APPENDIX_PARTITION_DIV = 'class="appendix-image-partition"'


def add_image(
    conn: sqlite3.Connection, evidence_id: int, name: str, discoveries: Iterable[Discovery],
) -> int:
    cursor = conn.execute(
        "INSERT INTO images(evidence_id, rel_path, filename, sha256, md5, first_discovered_by) "
        "VALUES (?, ?, ?, ?, ?, 'filesystem_images')",
        (evidence_id, name, name, name.ljust(64, "0"), name.ljust(32, "0")),
    )
    image_id = cursor.lastrowid
    # One run per discovery, so that equal rows (two runs) are allowed by the unique key
    for number, (discovered_by, partition, crtime) in enumerate(discoveries):
        conn.execute(
            "INSERT INTO image_discoveries(evidence_id, image_id, discovered_by, run_id, fs_path, "
            "partition_index, fs_crtime) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (evidence_id, image_id, discovered_by, f"r{number}", f"Pictures/{name}", partition, crtime),
        )
    conn.commit()
    return image_id


def render_images(conn, evidence_id, locale: str = "en") -> str:
    return ImagesModule().render(conn, evidence_id, {
        "_translations": get_translations(locale), "_locale": locale, "sort_by": "filename_asc",
    })


def render_appendix(conn, evidence_id, locale: str = "en") -> str:
    return AppendixImageListModule().render(conn, evidence_id, {
        "_translations": get_translations(locale), "_locale": locale, "sort_by": "filename_asc",
    })


def partition_lines(html: str, marker: str) -> list[str]:
    """Text of every partition line, in card order, whitespace collapsed."""
    import re

    lines = []
    for match in re.finditer(rf'<div {marker}>(.*?)</div>', html, re.S):
        text = re.sub(r"<[^>]+>", "", match.group(1))
        lines.append(" ".join(text.split()))
    return lines


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

class TestHelpers:
    def test_partitions_per_image_in_report_order(self, evidence_db, case_context):
        ev = case_context.evidence_id
        both = add_image(evidence_db, ev, "both.jpg", [
            ("filesystem_images", 2, None), ("filesystem_images", None, None),
            ("filesystem_images", 1, None), ("filesystem_images", 1, None),
        ])
        cache_only = add_image(evidence_db, ev, "cache.jpg", [("cache_simple", None, None)])

        never = add_image(evidence_db, ev, "never.jpg", [("filesystem_images", None, None)])

        partitions = fetch_image_partitions(evidence_db, [both, cache_only, never])

        # A NULL row next to recorded partitions (a run ingested before #122)
        # adds nothing; other extractors are not counted
        assert partitions == {both: [1, 2], never: [None]}

    def test_database_error_gives_no_partitions(self):
        conn = sqlite3.connect(":memory:")  # no image_discoveries table

        assert fetch_image_partitions(conn, [1, 2]) == {}
        conn.close()

    def test_no_label_with_one_partition(self):
        assert image_partition_labels({1: [1], 2: [1]}, {}) == {}
        assert image_partition_labels({}, {}) == {}

    def test_labels_with_more_than_one_partition(self):
        t = get_translations("en")
        assert image_partition_labels({1: [1, 2], 2: [2], 3: [None]}, t) == {
            1: "1, 2", 2: "2", 3: "Not recorded",
        }

    def test_many_images_are_read_in_chunks(self, evidence_db, case_context):
        ev = case_context.evidence_id
        ids = [
            add_image(evidence_db, ev, f"img{number:04d}.jpg", [("filesystem_images", number % 2, None)])
            for number in range(1200)
        ]

        partitions = fetch_image_partitions(evidence_db, ids)

        assert len(partitions) == 1200
        assert partitions[ids[0]] == [0] and partitions[ids[1]] == [1]

    def test_database_without_the_column_counts_as_not_recorded(self):
        conn = sqlite3.connect(":memory:")
        conn.execute(
            "CREATE TABLE image_discoveries (id INTEGER PRIMARY KEY, image_id INTEGER, discovered_by TEXT)"
        )
        conn.execute("INSERT INTO image_discoveries(image_id, discovered_by) VALUES (7, 'filesystem_images')")

        assert has_partition_column(conn, "image_discoveries") is False
        assert fetch_image_partitions(conn, [7]) == {7: [None]}
        conn.close()

    def test_unknown_table_is_refused(self):
        conn = sqlite3.connect(":memory:")
        with pytest.raises(ValueError):
            has_partition_column(conn, "images; DROP TABLE images")
        conn.close()


# ---------------------------------------------------------------------------
# Images module
# ---------------------------------------------------------------------------

class TestImagesModule:
    def test_one_partition_is_unchanged(self, evidence_db, case_context):
        ev = case_context.evidence_id
        add_image(evidence_db, ev, "a.jpg", [("filesystem_images", 1, None)])
        add_image(evidence_db, ev, "b.jpg", [("filesystem_images", 1, None), ("cache_simple", None, None)])

        html = render_images(evidence_db, ev)

        assert "a.jpg" in html and "b.jpg" in html
        assert PARTITION_DIV not in html

    def test_two_partitions_show_the_partitions_of_each_image(self, evidence_db, case_context):
        ev = case_context.evidence_id
        add_image(evidence_db, ev, "a.jpg", [("filesystem_images", 1, None), ("filesystem_images", 2, None)])
        add_image(evidence_db, ev, "b.jpg", [("filesystem_images", 2, None)])
        add_image(evidence_db, ev, "c.jpg", [("cache_simple", None, None)])

        html = render_images(evidence_db, ev)

        # c.jpg was not found by Filesystem Images: no line
        assert partition_lines(html, PARTITION_DIV) == ["Partition: 1, 2", "Partition: 2"]

    def test_german_label(self, evidence_db, case_context):
        ev = case_context.evidence_id
        add_image(evidence_db, ev, "a.jpg", [("filesystem_images", 1, None)])
        add_image(evidence_db, ev, "b.jpg", [("filesystem_images", None, None)])

        html = render_images(evidence_db, ev, "de")

        assert partition_lines(html, PARTITION_DIV) == ["Partition: 1", "Partition: Nicht erfasst"]

    def test_old_run_without_partition_next_to_a_new_run_is_unchanged(self, evidence_db, case_context):
        """Extracted again after the upgrade without a purge: the NULL rows of the old run are not a partition."""
        ev = case_context.evidence_id
        add_image(evidence_db, ev, "a.jpg", [("filesystem_images", None, None), ("filesystem_images", 1, None)])
        add_image(evidence_db, ev, "b.jpg", [("filesystem_images", None, None), ("filesystem_images", 1, None)])

        assert PARTITION_DIV not in render_images(evidence_db, ev)


# ---------------------------------------------------------------------------
# Image List appendix
# ---------------------------------------------------------------------------

class TestImageListAppendix:
    def test_one_partition_is_unchanged(self, evidence_db, case_context):
        ev = case_context.evidence_id
        add_image(evidence_db, ev, "a.jpg", [("filesystem_images", 1, "2020-01-01T10:00:00")])

        html = render_appendix(evidence_db, ev)

        assert APPENDIX_PARTITION_DIV not in html

    def test_two_partitions_show_the_partitions_of_each_image(self, evidence_db, case_context):
        ev = case_context.evidence_id
        add_image(evidence_db, ev, "a.jpg", [("filesystem_images", 2, None), ("filesystem_images", 1, None)])
        add_image(evidence_db, ev, "b.jpg", [("filesystem_images", 1, None)])

        html = render_appendix(evidence_db, ev)

        assert partition_lines(html, APPENDIX_PARTITION_DIV) == ["Partition: 1, 2", "Partition: 1"]

    def test_the_time_is_the_earliest_modified_time_of_the_file_with_its_kind(self, evidence_db, case_context):
        """The Creation Date override is gone (#193): it read ``fs_crtime``, a
        text column no extractor writes. The card shows the time of the
        picture: without a cache find the earliest modified time of its file
        over every partition, labelled with its kind and no partition."""
        ev = case_context.evidence_id
        image_id = add_image(evidence_db, ev, "a.jpg", [
            ("filesystem_images", 2, "2022-02-02T02:02:02"), ("filesystem_images", 1, "2023-03-03T03:03:03"),
        ])
        add_image(evidence_db, ev, "b.jpg", [("filesystem_images", 1, None)])
        # 2011-01-01 on partition 2, 2020-01-01 on partition 1
        for partition, epoch in ((2, 1293840000), (1, 1577836800)):
            evidence_db.execute(
                "UPDATE image_discoveries SET fs_mtime_epoch = ? WHERE image_id = ? AND partition_index = ?",
                (epoch, image_id, partition),
            )
        evidence_db.commit()

        html = render_appendix(evidence_db, ev)

        assert "File modified time (UTC):" in html
        assert "2011" in html
        assert "2020" not in html and "2022" not in html and "2023" not in html
        assert "Creation Date" not in html
        # b.jpg has no time: one time line only
        assert html.count('class="appendix-image-timestamp"') == 1
