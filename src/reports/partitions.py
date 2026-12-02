"""Partition order and labels for report modules that read ``os_indicators``.

Registry Reader and macOS Plist Reader read their files from every partition
of an image, so ``os_indicators`` rows carry the partition their hive or plist
was read from (``partition_index``, issue #93). The column is NULL on rows
written before it existed: the partition was not recorded then.

Report modules keep the rows of different partitions apart. They show the
partition only when the rows they list come from more than one partition, so
a report on a single installation looks the same as before.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Dict, Iterable, List, Tuple


def has_partition_column(db_conn: sqlite3.Connection) -> bool:
    """Return True if ``os_indicators`` has the ``partition_index`` column.

    Evidence databases opened by the application always have it. A database
    that was not opened that way may not; its rows are then reported as
    "partition not recorded" instead of failing the query.
    """
    try:
        return any(
            row[1] == "partition_index"
            for row in db_conn.execute("PRAGMA table_info(os_indicators)")
        )
    except sqlite3.Error:
        return False


def partition_column_sql(has_partition: bool, table_alias: str = "") -> str:
    """Return the SELECT expression for the partition of an ``os_indicators`` row.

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
