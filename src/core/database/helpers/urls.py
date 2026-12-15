"""
URL database helper functions.

This module provides CRUD operations for the urls and url_groups tables.

Extracted from db.py during database refactor.
"""
from __future__ import annotations

import sqlite3
from typing import Any, Dict, Iterable, List, Optional

from ..schema import FilterOp, OrderColumn, TABLE_SCHEMAS
from .generic import delete_by_run, get_rows, insert_row, insert_rows

__all__ = [
    "insert_url_row",
    "insert_urls",
    "get_urls",
    "get_url_by_id",
    "get_url_stats",
    "delete_urls_by_run",
    # URL groups
    "insert_url_groups",
    "get_url_groups",
    # Deduplication
    "analyze_url_duplicates",
    "deduplicate_urls",
]


def insert_url_row(
    conn: sqlite3.Connection,
    evidence_id: int,
    url: str,
    *,
    domain: Optional[str] = None,
    first_seen_utc: Optional[str] = None,
    last_seen_utc: Optional[str] = None,
    source_path: Optional[str] = None,
    discovered_by: Optional[str] = None,
    run_id: Optional[str] = None,
    partition_index: Optional[int] = None,
    fs_type: Optional[str] = None,
    logical_path: Optional[str] = None,
    forensic_path: Optional[str] = None,
    tags: Optional[str] = None,
    notes: Optional[str] = None,
) -> None:
    """
    Insert a single URL row with provenance.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        url: Discovered URL
        domain: Extracted domain
        first_seen_utc: First observation timestamp
        last_seen_utc: Last observation timestamp
        source_path: Original path in evidence
        discovered_by: Extractor signature
        run_id: Extraction run ID
        partition_index: E01 partition number
        fs_type: Filesystem type
        logical_path: Windows-style path
        forensic_path: Canonical E01 identifier
        tags: JSON-serialized tags
        notes: Investigator notes
    """
    record = {
        "url": url,
        "domain": domain,
        "first_seen_utc": first_seen_utc,
        "last_seen_utc": last_seen_utc,
        "source_path": source_path,
        "discovered_by": discovered_by,
        "run_id": run_id,
        "partition_index": partition_index,
        "fs_type": fs_type,
        "logical_path": logical_path,
        "forensic_path": forensic_path,
        "tags": tags,
        "notes": notes,
    }
    insert_row(conn, TABLE_SCHEMAS["urls"], evidence_id, record)


def insert_urls(conn: sqlite3.Connection, evidence_id: int, urls: Iterable[Dict[str, Any]], run_id: Optional[str] = None) -> int:
    """
    Insert multiple URLs in batch.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        urls: Iterable of URL records
        run_id: Optional run_id to inject into all records

    Returns:
        Number of URLs inserted
    """
    if run_id:
        urls = [{**u, "run_id": run_id} for u in urls]
    return insert_rows(conn, TABLE_SCHEMAS["urls"], evidence_id, urls)


def get_urls(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    domain: Optional[str] = None,
    url_filter: Optional[str] = None,
    discovered_by: Optional[str] = None,
    limit: int = 5000,
) -> List[Dict[str, Any]]:
    """
    Retrieve URLs for an evidence.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        domain: Optional domain filter (exact match)
        url_filter: Optional URL substring filter
        discovered_by: Optional extractor filter
        limit: Maximum rows to return

    Returns:
        List of URL records as dicts
    """
    filters: Dict[str, Any] = {}
    if domain:
        filters["domain"] = (FilterOp.EQ, domain)
    if url_filter:
        filters["url"] = (FilterOp.LIKE, f"%{url_filter}%")
    if discovered_by:
        filters["discovered_by"] = (FilterOp.LIKE, f"%{discovered_by}%")

    return get_rows(
        conn,
        TABLE_SCHEMAS["urls"],
        evidence_id,
        filters=filters or None,
        limit=limit,
    )


def get_url_by_id(conn: sqlite3.Connection, url_id: int) -> Optional[Dict[str, Any]]:
    """
    Get a single URL by ID.

    Returns:
        URL record as dict, or None if not found
    """
    row = conn.execute("SELECT * FROM urls WHERE id = ?", (url_id,)).fetchone()
    return dict(row) if row else None


def get_url_stats(conn: sqlite3.Connection, evidence_id: int) -> Dict[str, Any]:
    """
    Get URL statistics for an evidence.

    Returns:
        Dict with total_count, unique_domains, by_extractor
    """
    total = conn.execute(
        "SELECT COUNT(*) FROM urls WHERE evidence_id = ?",
        (evidence_id,)
    ).fetchone()[0]

    unique_domains = conn.execute(
        "SELECT COUNT(DISTINCT domain) FROM urls WHERE evidence_id = ?",
        (evidence_id,)
    ).fetchone()[0]

    by_extractor = {}
    for row in conn.execute(
        """
        SELECT discovered_by, COUNT(*) as count
        FROM urls
        WHERE evidence_id = ?
        GROUP BY discovered_by
        """,
        (evidence_id,)
    ):
        by_extractor[row["discovered_by"] or "unknown"] = row["count"]

    return {
        "total_count": total,
        "unique_domains": unique_domains,
        "by_extractor": by_extractor,
    }


def delete_urls_by_run(
    conn: sqlite3.Connection,
    evidence_id: int,
    run_id: str,
    *,
    discovered_by: Optional[Iterable[str]] = None,
) -> int:
    """
    Delete URLs from a specific extraction run.

    Used for idempotent re-ingestion. ``discovered_by`` limits the delete to
    the rows of these extractors when the run ID can be shared (#132).

    Returns:
        Number of rows deleted
    """
    return delete_by_run(
        conn, TABLE_SCHEMAS["urls"], evidence_id, run_id, discovered_by=discovered_by
    )


# ============================================================================
# URL Groups
# ============================================================================

def insert_url_groups(conn: sqlite3.Connection, evidence_id: int, groups: Iterable[Dict[str, Any]], run_id: Optional[str] = None) -> int:
    """
    Insert URL group records (domain aggregations).

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        groups: Iterable of group records
        run_id: Optional run_id to inject into all records

    Returns:
        Number of groups inserted
    """
    if run_id:
        groups = [{**g, "run_id": run_id} for g in groups]
    return insert_rows(conn, TABLE_SCHEMAS["url_groups"], evidence_id, groups)


def get_url_groups(
    conn: sqlite3.Connection,
    evidence_id: int,
    *,
    domain: Optional[str] = None,
    limit: int = 1000,
) -> List[Dict[str, Any]]:
    """
    Retrieve URL groups for an evidence.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        domain: Optional domain filter
        limit: Maximum rows to return

    Returns:
        List of URL group records as dicts
    """
    filters: Dict[str, Any] = {}
    if domain:
        filters["domain"] = (FilterOp.LIKE, f"%{domain}%")

    return get_rows(
        conn,
        TABLE_SCHEMAS["url_groups"],
        evidence_id,
        filters=filters or None,
        limit=limit,
    )


# ============================================================================
# URL Deduplication
# ============================================================================

def _build_unique_key_columns(
    unique_by_first_seen: bool,
    unique_by_last_seen: bool,
    unique_by_source: bool,
) -> List[str]:
    """Build list of columns that define uniqueness."""
    columns = ["url"]  # URL is always required
    if unique_by_first_seen:
        columns.append("first_seen_utc")
    if unique_by_last_seen:
        columns.append("last_seen_utc")
    if unique_by_source:
        columns.append("discovered_by")
    return columns


def analyze_url_duplicates(
    conn: sqlite3.Connection,
    evidence_id: int,
    sources: List[str],
    *,
    unique_by_first_seen: bool = True,
    unique_by_last_seen: bool = True,
    unique_by_source: bool = False,
) -> Dict[str, Any]:
    """
    Analyze URL duplicates based on uniqueness constraints.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        sources: List of discovered_by values to include
        unique_by_first_seen: Include first_seen_utc in uniqueness
        unique_by_last_seen: Include last_seen_utc in uniqueness
        unique_by_source: Include discovered_by in uniqueness

    Returns:
        Dict with:
            - total: Total URL count for selected sources
            - unique_count: Count after deduplication
            - duplicates: Number of duplicate rows to remove

    Initial implementation.
    """
    if not sources:
        return {"total": 0, "unique_count": 0, "duplicates": 0}

    # Build source filter
    placeholders = ", ".join("?" * len(sources))

    # Count total URLs for selected sources
    total_sql = f"""
        SELECT COUNT(*) FROM urls
        WHERE evidence_id = ? AND discovered_by IN ({placeholders})
    """
    total = conn.execute(total_sql, (evidence_id, *sources)).fetchone()[0]

    if total == 0:
        return {"total": 0, "unique_count": 0, "duplicates": 0}

    # Build uniqueness key columns
    key_columns = _build_unique_key_columns(
        unique_by_first_seen, unique_by_last_seen, unique_by_source
    )
    key_cols_sql = ", ".join(key_columns)

    # Count unique combinations
    unique_sql = f"""
        SELECT COUNT(*) FROM (
            SELECT {key_cols_sql}
            FROM urls
            WHERE evidence_id = ? AND discovered_by IN ({placeholders})
            GROUP BY {key_cols_sql}
        )
    """
    unique_count = conn.execute(unique_sql, (evidence_id, *sources)).fetchone()[0]

    duplicates = total - unique_count

    return {
        "total": total,
        "unique_count": unique_count,
        "duplicates": duplicates,
    }


def deduplicate_urls(
    conn: sqlite3.Connection,
    evidence_id: int,
    sources: List[str],
    *,
    unique_by_first_seen: bool = True,
    unique_by_last_seen: bool = True,
    unique_by_source: bool = False,
    progress_callback: Optional[callable] = None,
) -> Dict[str, Any]:
    """
    Deduplicate URLs based on uniqueness constraints.

    Of each group of duplicates the row with the lowest id stays; the other
    rows are deleted. The row that stays gets:
    - the earliest first_seen_utc (if not unique by it)
    - the latest last_seen_utc (if not unique by it)
    - the unique source_path values of the group (comma-separated)
    - the unique notes of the group (joined with "; ")
    - the sum of the occurrence_count values (a row without one counts 1)
    - in the ``tags`` column (text written by extractors), the sorted union
      of the values of the group: the items of a JSON list, a JSON string,
      and a value that is not JSON as it is. A JSON list that holds an
      object or a list adds its whole text as one value (and the items
      before that object or list). A column value that is any other JSON
      value (an object, a number, true, false, null), also one of the row
      that stays, is dropped; with no value left the column is NULL. A
      number, true, false or null in a JSON list is kept as such (1 and
      true, 0 and false are one value: the one met first is kept). When the
      group has values that cannot be sorted together (a text beside a
      number, true, false or null, or null beside a number, true or false),
      the sort raises ``TypeError`` and the run stops before its commit
      (nothing is changed once the caller rolls back).

    The tags of the deleted rows (``tag_associations``) are not carried over:
    the row that stays keeps only its own tags. The associations of a deleted
    row are not deleted; they keep the id of that row, which no longer
    exists, and ``tags.usage_count`` (the count of the Tags tab) still
    counts them. The list matches of a deleted row (``url_matches``) are deleted
    with it by ``ON DELETE CASCADE`` when the connection has foreign keys on
    (the connections of the application to an evidence database have); the
    row that stays keeps only its own matches.

    Args:
        conn: SQLite connection to evidence database
        evidence_id: Evidence ID
        sources: List of discovered_by values to include
        unique_by_first_seen: Include first_seen_utc in uniqueness
        unique_by_last_seen: Include last_seen_utc in uniqueness
        unique_by_source: Include discovered_by in uniqueness
        progress_callback: Optional callback(current, total) for progress

    Returns:
        Dict with:
            - total_before: URL count before deduplication
            - total_after: URL count after deduplication
            - duplicates_removed: Number of rows deleted
            - unique_urls_affected: Number of unique URL groups merged

    The run commits once, at its end, after the merges, the rebuild of the
    indexes and the count for ``total_after`` (issue #211). When it raises,
    nothing of the run is committed: the exception comes before that commit
    or from the commit itself, and a rollback by the caller takes back what
    the run changed.

    Initial implementation.
    """
    import json
    from datetime import datetime, timezone

    if not sources:
        return {
            "total_before": 0,
            "total_after": 0,
            "duplicates_removed": 0,
            "unique_urls_affected": 0,
        }

    # Build source filter
    placeholders = ", ".join("?" * len(sources))

    # Count total before
    total_before = conn.execute(
        f"SELECT COUNT(*) FROM urls WHERE evidence_id = ? AND discovered_by IN ({placeholders})",
        (evidence_id, *sources)
    ).fetchone()[0]

    if total_before == 0:
        return {
            "total_before": 0,
            "total_after": 0,
            "duplicates_removed": 0,
            "unique_urls_affected": 0,
        }

    # Build uniqueness key columns
    key_columns = _build_unique_key_columns(
        unique_by_first_seen, unique_by_last_seen, unique_by_source
    )
    key_cols_sql = ", ".join(key_columns)

    # Find all duplicate groups (groups with count > 1)
    # Returns the key columns and all IDs in the group
    groups_sql = f"""
        SELECT {key_cols_sql}, GROUP_CONCAT(id) as ids, COUNT(*) as cnt
        FROM urls
        WHERE evidence_id = ? AND discovered_by IN ({placeholders})
        GROUP BY {key_cols_sql}
        HAVING cnt > 1
    """

    groups = conn.execute(groups_sql, (evidence_id, *sources)).fetchall()
    total_groups = len(groups)

    if total_groups == 0:
        return {
            "total_before": total_before,
            "total_after": total_before,
            "duplicates_removed": 0,
            "unique_urls_affected": 0,
        }

    duplicates_removed = 0

    # SQLite variable limit (safe batch size, well under 999 limit)
    BATCH_SIZE = 500

    for i, group in enumerate(groups):
        if progress_callback:
            progress_callback(i + 1, total_groups)

        ids_str = group["ids"]
        ids = [int(x) for x in ids_str.split(",")]

        if len(ids) < 2:
            continue

        # Get all rows for this group (batched to avoid SQLite variable limit)
        rows = []
        for batch_start in range(0, len(ids), BATCH_SIZE):
            batch_ids = ids[batch_start:batch_start + BATCH_SIZE]
            id_placeholders = ", ".join("?" * len(batch_ids))
            batch_rows = conn.execute(
                f"SELECT * FROM urls WHERE id IN ({id_placeholders})",
                batch_ids
            ).fetchall()
            rows.extend([dict(r) for r in batch_rows])

        # Merge into first row (keep the one with lowest ID)
        rows.sort(key=lambda r: r["id"])
        keeper = rows[0]
        duplicates = rows[1:]

        # Merge source_path (comma-separated, unique values)
        all_paths = set()
        for r in rows:
            if r.get("source_path"):
                # Handle already comma-separated paths
                for p in r["source_path"].split(", "):
                    if p.strip():
                        all_paths.add(p.strip())
        merged_paths = ", ".join(sorted(all_paths)) if all_paths else None

        # Merge first_seen_utc (earliest) if not unique by it
        if not unique_by_first_seen:
            timestamps = [r.get("first_seen_utc") for r in rows if r.get("first_seen_utc")]
            if timestamps:
                keeper["first_seen_utc"] = min(timestamps)

        # Merge last_seen_utc (latest) if not unique by it
        if not unique_by_last_seen:
            timestamps = [r.get("last_seen_utc") for r in rows if r.get("last_seen_utc")]
            if timestamps:
                keeper["last_seen_utc"] = max(timestamps)

        # Merge the tags column (text of the extractors; union). The tags
        # of tag_associations are not touched.
        all_tags = set()
        for r in rows:
            if r.get("tags"):
                try:
                    tags = json.loads(r["tags"])
                    if isinstance(tags, list):
                        all_tags.update(tags)
                    elif isinstance(tags, str):
                        all_tags.add(tags)
                except (json.JSONDecodeError, TypeError):
                    # Plain string tag
                    if r["tags"]:
                        all_tags.add(r["tags"])
        merged_tags = json.dumps(sorted(all_tags)) if all_tags else None

        # Merge notes (concatenate unique)
        all_notes = set()
        for r in rows:
            if r.get("notes"):
                all_notes.add(r["notes"])
        merged_notes = "; ".join(sorted(all_notes)) if all_notes else None

        # Calculate total occurrence count (sum of all, with default 1 for rows without it)
        total_occurrences = sum(r.get("occurrence_count") or 1 for r in rows)

        # Update the keeper row
        conn.execute(
            """
            UPDATE urls SET
                source_path = ?,
                first_seen_utc = ?,
                last_seen_utc = ?,
                tags = ?,
                notes = ?,
                occurrence_count = ?
            WHERE id = ?
            """,
            (
                merged_paths,
                keeper.get("first_seen_utc"),
                keeper.get("last_seen_utc"),
                merged_tags,
                merged_notes,
                total_occurrences,
                keeper["id"],
            )
        )

        # Delete duplicate rows (batched to avoid SQLite variable limit)
        duplicate_ids = [r["id"] for r in duplicates]
        for batch_start in range(0, len(duplicate_ids), BATCH_SIZE):
            batch_ids = duplicate_ids[batch_start:batch_start + BATCH_SIZE]
            dup_placeholders = ", ".join("?" * len(batch_ids))
            conn.execute(
                f"DELETE FROM urls WHERE id IN ({dup_placeholders})",
                batch_ids
            )

        duplicates_removed += len(duplicate_ids)

    # Rebuild indexes for performance. Still in the transaction of the run,
    # as the count below: an error here leaves every URL as before the run
    # once the caller rolls back (issue #211).
    conn.execute("REINDEX idx_urls_evidence")
    conn.execute("REINDEX idx_urls_domain")
    conn.execute("REINDEX idx_urls_url")
    conn.execute("REINDEX idx_urls_evidence_domain")
    conn.execute("REINDEX idx_urls_evidence_source")
    conn.execute("REINDEX idx_urls_evidence_first_seen")
    conn.execute("REINDEX idx_urls_evidence_last_seen")
    # Reindex occurrence count if it exists. An error is passed over only
    # when it did not end the transaction of the run: SQLite rolls a
    # transaction back by itself on some errors (I/O error, out of memory),
    # and the run must not go on and report merges that were taken back.
    was_open = conn.in_transaction
    try:
        conn.execute("REINDEX idx_urls_evidence_occurrence")
    except Exception:
        if was_open and not conn.in_transaction:
            raise
        # Index may not exist in older databases
    was_open = conn.in_transaction
    try:
        conn.execute("REINDEX idx_urls_evidence_domain_nocase_first_seen")
    except sqlite3.OperationalError:
        if was_open and not conn.in_transaction:
            raise
        # Added by evidence migration 0004; absent in minimal schemas

    # Count total after
    total_after = conn.execute(
        f"SELECT COUNT(*) FROM urls WHERE evidence_id = ? AND discovered_by IN ({placeholders})",
        (evidence_id, *sources)
    ).fetchone()[0]

    # The one commit of the run
    conn.commit()

    return {
        "total_before": total_before,
        "total_after": total_after,
        "duplicates_removed": duplicates_removed,
        "unique_urls_affected": total_groups,
    }
