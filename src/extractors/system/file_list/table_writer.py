"""
Writing rows to the file_list table.

Shared by the two generators of the File List extractor: the fls generation
for an E01 image and the folder walk for directory evidence. Both write the
same columns with INSERT OR IGNORE and drop the non-unique indexes while they
write.
"""
from __future__ import annotations

import logging
import sqlite3
from typing import Iterable, Sequence

try:
    from core.logging import get_logger
    logger = get_logger("extractors.system.file_list.table_writer")
except Exception:
    logger = logging.getLogger(__name__)

__all__ = [
    "GenerationCancelled",
    "FILE_LIST_INDEXES",
    "ROW_COLUMNS",
    "ensure_unique_index",
    "drop_indexes",
    "create_indexes",
    "insert_rows",
]

class GenerationCancelled(InterruptedError):
    """
    The generation was cancelled; ``result`` says how far it got.

    Raised by the generate() of both generators. The rows written before the
    cancellation stay in the file list, so the result of the fls generation
    names every detected partition, also the ones that were not listed
    completely.
    """

    def __init__(self, message: str, result):
        super().__init__(message)
        self.result = result


# Indexes to drop before bulk insert and recreate after
# NOTE: idx_file_list_unique_path is NOT included because it's required for
# INSERT OR IGNORE to work correctly. Without the unique constraint,
# INSERT OR IGNORE won't detect duplicates and will insert them anyway.
FILE_LIST_INDEXES = [
    "idx_file_list_extension",
    "idx_file_list_evidence_extension",
    "idx_file_list_partition",
    "idx_file_list_name",
    "idx_file_list_path",
    # "idx_file_list_unique_path",  # Keep this! Required for INSERT OR IGNORE
]

# Order of the values of one row for insert_rows()
ROW_COLUMNS = (
    "evidence_id", "file_path", "file_name", "extension",
    "size_bytes", "created_ts", "modified_ts", "accessed_ts",
    "md5_hash", "sha1_hash", "sha256_hash", "file_type",
    "deleted", "metadata", "import_source", "import_timestamp",
    "partition_index", "inode",
)

_INSERT_SQL = (
    f"INSERT OR IGNORE INTO file_list ({', '.join(ROW_COLUMNS)}) "
    f"VALUES ({', '.join('?' for _ in ROW_COLUMNS)})"
)


def ensure_unique_index(conn: sqlite3.Connection) -> None:
    """Ensure the unique index exists before bulk insert.

    This is critical for INSERT OR IGNORE to work correctly.
    Without this index, duplicates will be inserted instead of ignored.
    """
    try:
        conn.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS idx_file_list_unique_path
            ON file_list(evidence_id, COALESCE(partition_index, -1), file_path)
        """)
        conn.commit()
    except sqlite3.Error as e:
        logger.warning("Could not ensure unique index (may need deduplication): %s", e)


def drop_indexes(conn: sqlite3.Connection) -> None:
    """Drop indexes for faster bulk insert (except unique constraint)."""
    for index_name in FILE_LIST_INDEXES:
        try:
            conn.execute(f"DROP INDEX IF EXISTS {index_name}")
        except sqlite3.Error:
            pass  # Index may not exist
    conn.commit()
    logger.debug("Dropped file_list indexes for bulk insert (kept unique constraint)")


def create_indexes(conn: sqlite3.Connection) -> None:
    """Recreate indexes after bulk insert."""
    index_definitions = [
        "CREATE INDEX IF NOT EXISTS idx_file_list_extension ON file_list(extension)",
        "CREATE INDEX IF NOT EXISTS idx_file_list_evidence_extension ON file_list(evidence_id, extension)",
        "CREATE INDEX IF NOT EXISTS idx_file_list_partition ON file_list(evidence_id, partition_index)",
        "CREATE INDEX IF NOT EXISTS idx_file_list_name ON file_list(file_name)",
        "CREATE INDEX IF NOT EXISTS idx_file_list_path ON file_list(file_path)",
        # Use COALESCE to match schema definition - handles NULL partition_index correctly
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_file_list_unique_path ON file_list(evidence_id, COALESCE(partition_index, -1), file_path)",
    ]
    for sql in index_definitions:
        try:
            conn.execute(sql)
        except sqlite3.Error as e:
            logger.warning("Failed to create index: %s - %s", sql, e)
    conn.commit()
    logger.debug("Recreated file_list indexes")


def insert_rows(conn: sqlite3.Connection, rows: Iterable[Sequence]) -> None:
    """
    Insert rows (values in the order of ROW_COLUMNS) and commit.

    INSERT OR IGNORE: the first row of an (evidence_id, partition_index,
    file_path) stays, a later one with the same key is dropped.
    """
    rows = list(rows)
    if not rows:
        return
    try:
        conn.executemany(_INSERT_SQL, rows)
        conn.commit()
    except sqlite3.Error as e:
        logger.error("Batch insert failed: %s", e)
        raise
