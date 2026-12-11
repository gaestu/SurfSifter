"""
Process log database helper functions.

This module provides CRUD operations for the process_log table.

Extracted from db.py during database refactor.
"""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

__all__ = [
    "insert_process_log",
    "get_process_logs",
    "create_process_log",
    "finalize_process_log",
    "get_tool_call_rows",
]


def _utc_now() -> str:
    """Return current UTC time as ISO 8601 string (without microseconds)."""
    return datetime.now(tz=timezone.utc).replace(microsecond=0).isoformat()


def insert_process_log(
    conn: sqlite3.Connection,
    evidence_id: int,
    tool_name: str,
    command_line: str,
    *,
    started_at: Optional[str] = None,
    finished_at: Optional[str] = None,
    exit_code: Optional[int] = None,
    output_path: Optional[str] = None,
    run_id: Optional[str] = None,
    extractor_name: Optional[str] = None,
    extractor_version: Optional[str] = None,
    record_count: Optional[int] = None,
    metadata: Optional[str] = None,
    records_ingested: Optional[int] = None,
) -> int:
    """
    Insert a process log entry (forensic audit trail).

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        tool_name: Name of the tool/extractor (stored in ``task`` column)
        command_line: Full command line or invocation details
        started_at: ISO 8601 start timestamp
        finished_at: ISO 8601 finish timestamp
        exit_code: Process exit code (0=success)
        output_path: Path to output files (stored in ``log_file_path`` column)
        run_id: Extraction run ID
        extractor_name: Extractor identifier for ``extractor_name`` column;
            defaults to *tool_name* when not given
        extractor_version: Extractor version string
        record_count: Number of records an extraction found
            (``records_extracted``)
        records_ingested: Number of rows an ingestion wrote (#168): a row
            written by an ingestion puts its count here, not in
            ``record_count``
        metadata: JSON-serialized additional metadata (stored in
            ``warnings_json`` column for schema compatibility)

    Returns:
        Process log row ID
    """
    if started_at is None:
        started_at = _utc_now()

    cursor = conn.execute(
        """
        INSERT INTO process_log (
            evidence_id, task, command, started_at_utc, finished_at_utc,
            exit_code, log_file_path, run_id, extractor_name, extractor_version,
            records_extracted, warnings_json, records_ingested
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            evidence_id, tool_name, command_line, started_at, finished_at,
            exit_code, output_path, run_id,
            extractor_name if extractor_name is not None else tool_name,
            extractor_version, record_count, metadata, records_ingested,
        )
    )
    conn.commit()
    return cursor.lastrowid


def get_process_logs(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    tool_name: Optional[str] = None,
    run_id: Optional[str] = None,
    limit: int = 1000,
) -> List[Dict[str, Any]]:
    """
    Retrieve process log entries for an evidence.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        tool_name: Optional tool name filter
        run_id: Optional run_id filter
        limit: Maximum rows to return

    Returns:
        List of process log records ordered by started_at DESC
    """
    conditions = ["evidence_id = ?"]
    params: List[Any] = [evidence_id]

    if tool_name:
        conditions.append("task = ?")
        params.append(tool_name)
    if run_id:
        conditions.append("run_id = ?")
        params.append(run_id)

    params.append(limit)
    rows = conn.execute(
        f"""
        SELECT * FROM process_log
        WHERE {' AND '.join(conditions)}
        ORDER BY started_at_utc DESC
        LIMIT ?
        """,
        params
    ).fetchall()

    return [dict(row) for row in rows]


def get_tool_call_rows(
    conn: sqlite3.Connection,
    evidence_id: int,
) -> List[Dict[str, Any]]:
    """
    The process_log rows of the external program calls of an evidence.

    A call of an external program has a row of its own whose
    ``extractor_name`` is ``<extractor>:<task>``, ``task`` being the tool
    (the rows of ``extractors._shared.tool_calls``, issue #126, and the icat
    row of Firefox Cache, issue #120). The tool record (path, version) is in
    ``warnings_json``. The SwiftBeaver call that an ingestion records for
    output of a version before #126 has ``<extractor>:tool`` (``task``
    ``swiftbeaver``, no tool record); it is returned too. Rows of extractor
    runs, ingestions and summaries (``<name>:ingest``,
    ``<name>:ingest_summary``) do not have these forms and are not returned.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID

    Returns:
        The rows as dicts, in the order they were written (``id``)
    """
    cursor = conn.execute(
        """
        SELECT * FROM process_log
        WHERE evidence_id = ?
          AND task IS NOT NULL AND task != ''
          AND (
                (length(extractor_name) > length(task) + 1
                 AND substr(extractor_name, -length(task) - 1) = ':' || task)
             OR (length(extractor_name) > 5
                 AND substr(extractor_name, -5) = ':tool')
          )
        ORDER BY id
        """,
        (evidence_id,),
    )
    columns = [description[0] for description in cursor.description]
    return [dict(zip(columns, row)) for row in cursor.fetchall()]


def create_process_log(
    conn: sqlite3.Connection,
    evidence_id: Optional[int],
    task: str,
    command: Optional[str],
    *,
    run_id: Optional[str] = None,
) -> int:
    """
    Create a new process log entry (for tracking task start).

    Args:
        conn: SQLite connection
        evidence_id: Evidence ID (can be None for case-level tasks)
        task: Task/tool name
        command: Command line or invocation details
        run_id: The run id of the task (issue #168): the one the rows it
            writes carry

    Returns:
        Process log row ID
    """
    with conn:
        cur = conn.execute(
            """
            INSERT INTO process_log(
                evidence_id, task, command, started_at_utc, run_id
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (evidence_id, task, command, _utc_now(), run_id),
        )
    return int(cur.lastrowid)


def finalize_process_log(
    conn: sqlite3.Connection,
    log_id: int,
    *,
    exit_code: int,
    stdout: Optional[str],
    stderr: Optional[str],
    status: Optional[str] = None,
    records_ingested: Optional[int] = None,
) -> bool:
    """
    Finalize a process log entry with completion status.

    A row is completed once: a row that has ended (``finished_at_utc`` is
    set) is not changed (issue #168, audit records are append-only).

    Args:
        conn: SQLite connection
        log_id: Process log row ID from create_process_log()
        exit_code: Process exit code (0=success)
        stdout: Standard output content
        stderr: Standard error content
        status: How the task ended, as for an ingestion (migration 0017):
            ``success``; ``partial`` (it kept part of its work, ``stderr``
            says what is missing or why it stopped); ``error`` or
            ``cancelled`` (the database was not changed). None leaves the
            column NULL.
        records_ingested: The number of rows the task wrote or changed

    Returns:
        Whether the row was completed (False: it had ended already, or
        there is no such row)
    """
    assignments = ["finished_at_utc = ?", "exit_code = ?", "stdout = ?", "stderr = ?"]
    values: List[Any] = [_utc_now(), exit_code, stdout, stderr]
    # Named only when given: a row of a caller that records neither keeps
    # working on a table without the status column
    if status is not None:
        assignments.append("status = ?")
        values.append(status)
    if records_ingested is not None:
        assignments.append("records_ingested = ?")
        values.append(records_ingested)
    values.append(log_id)
    with conn:
        cursor = conn.execute(
            f"UPDATE process_log SET {', '.join(assignments)} "
            "WHERE id = ? AND finished_at_utc IS NULL",
            values,
        )
    return cursor.rowcount > 0