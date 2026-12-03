"""Partition order and labels for report modules.

Registry Reader and macOS Plist Reader read their files from every partition
of an image, so ``os_indicators`` rows carry the partition their hive or plist
was read from (``partition_index``, issue #93). Filesystem Images does the
same for images: ``image_discoveries.partition_index`` (issue #122). The
column is NULL on rows written before it existed: the partition was not
recorded then.

Report modules keep the rows of different partitions apart. They show the
partition only when the rows they list come from more than one partition, so
a report on a single installation looks the same as before.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Dict, Iterable, List, Sequence, Tuple


# Tables whose rows carry the partition of their source file
_PARTITION_TABLES = frozenset({"os_indicators", "image_discoveries"})


def has_partition_column(
    db_conn: sqlite3.Connection, table: str = "os_indicators"
) -> bool:
    """Return True if ``table`` has the ``partition_index`` column.

    ``table`` is ``os_indicators`` or ``image_discoveries``. Evidence
    databases opened by the application always have the column. A database
    that was not opened that way may not; its rows are then reported as
    "partition not recorded" instead of failing the query.
    """
    if table not in _PARTITION_TABLES:
        raise ValueError(f"Unknown table with a partition column: {table!r}")
    try:
        return any(
            row[1] == "partition_index"
            for row in db_conn.execute(f"PRAGMA table_info({table})")
        )
    except sqlite3.Error:
        return False


def partition_column_sql(has_partition: bool, table_alias: str = "") -> str:
    """Return the SELECT expression for the partition of a row.

    For a table with a partition column (``os_indicators``,
    ``image_discoveries``).

    ``has_partition`` is the result of ``has_partition_column``. Without the
    column the expression is ``NULL AS partition_index``, so the row is
    reported as "partition not recorded".
    """
    if not has_partition:
        return "NULL AS partition_index"
    return f"{table_alias}.partition_index" if table_alias else "partition_index"


def partition_sort_key(partition: Any) -> Tuple[int, int, str]:
    """Sort key: partition number ascending, "not recorded" (NULL) last.

    A value that is not an integer cannot come from the extractors; it sorts
    after the numbers by its text so that the order is still stable.
    """
    if partition is None:
        return (2, 0, "")
    if isinstance(partition, int):
        return (0, partition, "")
    return (1, 0, str(partition))


def count_partitions(partitions: Iterable[Any]) -> int:
    """Number of distinct partitions among the given values (NULL counts as one)."""
    return len({partition_sort_key(partition) for partition in partitions})


def split_by_partition(
    rows: Iterable[Dict[str, Any]], key: str = "partition_index"
) -> List[Tuple[Any, List[Dict[str, Any]]]]:
    """Split rows into one list per partition, in report order.

    The rows of a partition keep the order they came in.
    """
    groups: Dict[Tuple[int, int, str], Tuple[Any, List[Dict[str, Any]]]] = {}
    for row in rows:
        partition = row.get(key)
        groups.setdefault(partition_sort_key(partition), (partition, []))[1].append(row)
    return [groups[sort_key] for sort_key in sorted(groups)]


def partition_heading(partition: Any, t: Dict[str, str]) -> str:
    """Heading for the block of one partition, e.g. "Partition 2"."""
    if partition is None:
        return t.get("partition_not_recorded", "Partition not recorded")
    return t.get("partition_number", "Partition {number}").replace(
        "{number}", str(partition)
    )


def partition_cell(partition: Any, t: Dict[str, str]) -> str:
    """Cell text for a "Partition" column, e.g. "2"."""
    if partition is None:
        return t.get("partition_value_not_recorded", "Not recorded")
    return str(partition)


# Most SQLite builds allow 999 or more host parameters per statement
_IMAGE_ID_CHUNK_SIZE = 500


def fetch_image_partitions(
    db_conn: sqlite3.Connection, image_ids: Sequence[int]
) -> Dict[int, List[Any]]:
    """Partitions Filesystem Images found each image on (issue #122).

    Returns image id -> distinct ``image_discoveries.partition_index`` values
    of its ``filesystem_images`` discoveries, in report order. Images without
    such a discovery are left out. NULL ("not recorded") is kept only for an
    image without a recorded partition: a NULL row next to one with a
    partition comes from a run ingested before #122 and adds nothing. Without
    the column (a database not opened by the application) every discovery
    counts as "not recorded".

    A database error gives an empty result, so the report is rendered
    without the partition line, as the other optional image lookups do.
    """
    if not image_ids:
        return {}
    found: Dict[int, Dict[Tuple[int, int, str], Any]] = {}
    try:
        partition_sql = partition_column_sql(
            has_partition_column(db_conn, "image_discoveries")
        )
        ids = list(image_ids)
        for start in range(0, len(ids), _IMAGE_ID_CHUNK_SIZE):
            chunk = ids[start:start + _IMAGE_ID_CHUNK_SIZE]
            placeholders = ",".join("?" * len(chunk))
            cursor = db_conn.execute(
                f"""
                SELECT DISTINCT image_id, {partition_sql}
                FROM image_discoveries
                WHERE image_id IN ({placeholders})
                  AND discovered_by = 'filesystem_images'
                """,
                chunk,
            )
            for image_id, partition in cursor.fetchall():
                found.setdefault(image_id, {})[partition_sort_key(partition)] = partition
    except sqlite3.Error:
        return {}
    result: Dict[int, List[Any]] = {}
    for image_id, by_key in found.items():
        partitions = [by_key[key] for key in sorted(by_key)]
        recorded = [partition for partition in partitions if partition is not None]
        result[image_id] = recorded or partitions
    return result


def image_partition_labels(
    image_partitions: Dict[int, List[Any]], t: Dict[str, str]
) -> Dict[int, str]:
    """Partition line text per image, e.g. "1, 2"; empty with one partition.

    Follows the report rule: the partition is shown only when the images
    listed come from more than one partition, so a report on a single
    partition looks the same as before.
    """
    if count_partitions(
        partition for partitions in image_partitions.values() for partition in partitions
    ) <= 1:
        return {}
    return {
        image_id: ", ".join(partition_cell(partition, t) for partition in partitions)
        for image_id, partitions in image_partitions.items()
    }
