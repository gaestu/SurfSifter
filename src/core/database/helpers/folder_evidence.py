"""
Folder evidence options (issue #146).

One row per evidence in ``folder_evidence_options`` keeps what was chosen
when a folder was added as evidence. The File List extractor reads it for
every run on that folder.
"""
from __future__ import annotations

import sqlite3
from typing import Any, Dict, Optional

__all__ = [
    "set_folder_evidence_options",
    "get_folder_evidence_options",
]


def set_folder_evidence_options(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    store_file_times: bool,
    writable_when_added: Optional[bool],
    recorded_at_utc: str,
    resolved_folder: Optional[str] = None,
) -> None:
    """
    Write the options of a folder evidence; an existing row is replaced.

    Args:
        conn: Connection to the evidence database
        evidence_id: Evidence ID
        store_file_times: True when the file times of the folder are the
            original times and go into the file list
        writable_when_added: Whether the folder could be written to when
            it was added; None when that is not known
        recorded_at_utc: ISO 8601 UTC time of the choice (set by the caller)
        resolved_folder: The folder with every link in its path resolved,
            as it was when the folder was added
    """
    writable = None if writable_when_added is None else int(bool(writable_when_added))
    conn.execute(
        """
        INSERT INTO folder_evidence_options
            (evidence_id, store_file_times, writable_when_added, resolved_folder, recorded_at_utc)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(evidence_id) DO UPDATE SET
            store_file_times = excluded.store_file_times,
            writable_when_added = excluded.writable_when_added,
            resolved_folder = excluded.resolved_folder,
            recorded_at_utc = excluded.recorded_at_utc
        """,
        (int(evidence_id), int(bool(store_file_times)), writable, resolved_folder, recorded_at_utc),
    )
    conn.commit()


def get_folder_evidence_options(
    conn: sqlite3.Connection, evidence_id: int
) -> Optional[Dict[str, Any]]:
    """
    Return the options of a folder evidence, or None when it has no row.

    Returns:
        ``{"store_file_times": bool, "writable_when_added": bool or None,
        "resolved_folder": str or None, "recorded_at_utc": str}``
    """
    row = conn.execute(
        """
        SELECT store_file_times, writable_when_added, recorded_at_utc, resolved_folder
        FROM folder_evidence_options
        WHERE evidence_id = ?
        """,
        (int(evidence_id),),
    ).fetchone()
    if row is None:
        return None
    writable = row[1]
    return {
        "store_file_times": bool(row[0]),
        "writable_when_added": None if writable is None else bool(writable),
        "resolved_folder": row[3],
        "recorded_at_utc": row[2],
    }
