"""
File list-based multi-partition discovery for extractors.

This module provides utilities for discovering artifacts across ALL partitions
in an E01 image by querying the pre-populated file_list table instead of
walking the filesystem (which only scans the auto-selected main partition).

Features:
- SQL-based discovery (fast, seconds vs minutes)
- Multi-partition support with partition_index preservation
- Context manager for safe partition handle management

The file list is the only source for discovery (#91). An extractor that uses
it calls ``require_file_list`` first and never searches a filesystem in its
place: not when the evidence has no file list (the run ends with an error
through ``abort_on_file_list_error``), and not when the file list has no
match (nothing was found). Any exception of the discovery step ends the run
with an error (``abort_on_discovery_error``, #153).

Usage:
    from extractors._shared.file_list_discovery import (
        discover_from_file_list,
        open_listed_partition,
        PartitionUnavailable,
        record_skipped_partition,
    )
    from extractors._shared.listed_file_read import read_listed_file

    # Discover History files across all partitions
    result = discover_from_file_list(
        evidence_conn, evidence_id,
        filename_patterns=["History"],
        path_patterns=["%Chrome%", "%Google%Chrome%"],
    )

    # Read every file from the partition the file list gives for it, with
    # its row (#227), and skip a partition that cannot be read (#79, #90)
    for partition_idx, matches in sorted(result.matches_by_partition.items()):
        try:
            with open_listed_partition(evidence_fs, partition_idx) as fs:
                for match in matches:
                    data = read_listed_file(fs, match.file_path, match).content
        except PartitionUnavailable as exc:
            record_skipped_partition(
                manifest_data, callbacks, partition_idx,
                [match.file_path for match in matches], exc.reason,
            )

See Also:
    - planning/wip/multi_partition_discovery.md for design
    - src/extractors/media/filesystem_images/extractor.py for reference implementation
"""
from __future__ import annotations

import fnmatch
import json
import posixpath
import re
import sqlite3
import string
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple, TYPE_CHECKING

from core.evidence_fs import is_ewf_first_segment, listed_metadata_address
from core.logging import get_logger
from .file_list_marks import is_realloc as _is_realloc
from .listed_file_read import listed_row
from .log_text import EVIDENCE_TEXT_LIMIT, log_safe
from .path_utils import glob_pattern_to_regex, normalize_evidence_path

if TYPE_CHECKING:
    from core.evidence_fs import PyEwfTskFS

__all__ = [
    "FileListMatch",
    "FileListDiscoveryResult",
    "FileListError",
    "FileListMissingError",
    "FileListQueryError",
    "discover_from_file_list",
    "discover_root_globs",
    "listed_file_states",
    "listed_live_rows",
    "listed_other_case_rows",
    "same_listed_path",
    "one_row_per_path",
    "same_listed_partition",
    "LISTED",
    "LISTED_DELETED",
    "open_partition_for_extraction",
    "glob_to_sql_like",
    "get_ewf_paths_from_evidence_fs",
    "get_open_partition_index",
    "is_on_open_filesystem",
    "unreadable_partition_reason",
    "record_skipped_partition",
    "record_failed_copy",
    "record_failed_copies",
    "record_discovery_notes",
    "open_listed_partition",
    "open_partition_handle",
    "close_partition_handle",
    "PartitionUnavailable",
    "NO_EWF_PATHS_REASON",
    "check_file_list_available",
    "require_file_list",
    "abort_extraction",
    "abort_on_file_list_error",
    "abort_on_discovery_error",
    "discovery_error_message",
    "file_list_error_message",
    "file_list_error_title",
    "FILE_LIST_ERROR_TITLE",
    "FILE_LIST_REQUIRED_TITLE",
    "FILE_LIST_REQUIRED_MESSAGE",
]

# Under the application logger, so that a failed query reaches processing.log
LOGGER = get_logger("extractors._shared.file_list_discovery")

# Serialises open_partition_handle (worker threads open partitions with it)
_OPEN_HANDLE_LOCK = threading.Lock()

# Largest number of patterns (file name and path patterns together) in one
# query. SQLite fails with "Expression tree is too large" at a depth of 1000,
# which a list of about 990 OR-ed patterns reaches, and builds before 3.32
# accept at most 999 bound values per query. 850 stays below both and leaves
# room for the extension and partition filters. Selections of up to 850
# patterns stay one query.
MAX_PATTERNS_PER_QUERY = 850

# Title of the error a run ends with when a file_list query failed
FILE_LIST_ERROR_TITLE = "File list discovery failed"

# Title and message of the error a run ends with when the evidence has no
# file list. The same text for every extractor.
FILE_LIST_REQUIRED_TITLE = "File list required"
FILE_LIST_REQUIRED_MESSAGE = (
    "No file list for this evidence. The extractor finds files through the "
    "file list and does not search the filesystem. Run the File List extractor first."
)

# Why the files of a numbered partition are not copied from evidence that is
# not an EWF image (directory evidence)
NO_EWF_PATHS_REASON = "the evidence has no EWF paths, so the partition cannot be opened"


class FileListError(RuntimeError):
    """
    The file list cannot be used for discovery, so the run must end with an
    error (see ``abort_on_file_list_error``).

    Either the evidence has no file list (``FileListMissingError``) or a
    query of it failed (``FileListQueryError``). In both cases the extractor
    must not search a filesystem in its place.
    """


class FileListMissingError(FileListError):
    """
    The evidence has no file list: no database connection was passed, or the
    ``file_list`` table has no rows for the evidence.

    Raised by ``require_file_list``. The message is always
    ``FILE_LIST_REQUIRED_MESSAGE``: every extractor reports the same text.
    """

    def __init__(self) -> None:
        super().__init__(FILE_LIST_REQUIRED_MESSAGE)


class FileListQueryError(FileListError):
    """
    A file_list query failed, so it is not known which files exist.

    Raised by ``check_file_list_available`` and ``discover_from_file_list``
    (and by the helpers built on them) for a database error: a locked
    database, a missing ``file_list`` table, a query SQLite rejects. The
    message is the SQLite error. An extractor that opens the evidence
    database itself raises it too when the database cannot be opened.

    It must end the run with an error (see ``abort_on_file_list_error``). It
    must not be handled like "no file list" or "no match", and the open
    partition must not be searched in its place.

    ``listed_file_states`` raises it too. That lookup is not discovery: it
    checks files that could not be read, and a caller that gets the error
    treats those files as present (failed copies, run ``partial``) instead
    of ending the run (Chromium Extensions, #135).
    """


@dataclass
class FileListMatch:
    """
    Single file match from file_list query.

    Attributes:
        file_path: Full path within the filesystem (e.g., "Users/John/AppData/...")
        file_name: Filename only (e.g., "History")
        partition_index: Partition index (1-based for partitioned disks, 0 for direct FS)
        inode: Inode number for direct extraction via icat (optional)
        size_bytes: File size in bytes (optional)
        extension: File extension (e.g., ".sqlite")
        listed_address: The metadata address a read of the file may use
            (``extractors._shared.listed_file_read``, #227): ``inode`` for a
            row of a file that is not deleted, which ``fls`` wrote for a
            partition with a number, else None. A row of a folder evidence,
            of a CSV import of an older case (which can have the number of
            another tool in its ``inode`` column), of a deleted file or
            without a partition number has None and is read by its path
            (the rule of ``core.evidence_fs.listed_metadata_address``).
        listed_inode: The ``inode`` column as it is stored, where it is
            text: on NTFS ``<MFT entry>-<attribute type>-<attribute id>``,
            the attribute the row is of (for a row ``name:stream`` the
            named stream). ``inode`` is the first part of it.
    """
    file_path: str
    file_name: str
    partition_index: int
    inode: Optional[int] = None
    size_bytes: Optional[int] = None
    extension: Optional[str] = None
    deleted: bool = False
    # fls marked the deleted name "(deleted-realloc)": its metadata record is
    # allocated again and may describe another file now (#121)
    realloc: bool = False
    listed_address: Optional[int] = None
    listed_inode: Optional[str] = None

    def to_dict(self) -> Dict:
        """Convert to dictionary for extractor compatibility."""
        d = {
            # What a read of the file needs (listed_file_read.listed_row)
            **listed_row(self),
            "file_path": self.file_path,
            "file_name": self.file_name,
            "partition_index": self.partition_index,
            "inode": self.inode,
            "size_bytes": self.size_bytes,
            "extension": self.extension,
            # Common aliases used by extractors
            "logical_path": self.file_path,
            "path": self.file_path,
        }
        if self.deleted:
            d["deleted"] = True
        if self.realloc:
            d["realloc"] = True
        return d


@dataclass
class FileListDiscoveryResult:
    """
    Results from file_list discovery, grouped by partition.

    Attributes:
        matches_by_partition: Dict mapping partition_index -> list of FileListMatch
        total_matches: Total number of matches across all partitions
        partitions_with_matches: List of partition indices that have matches
        query_info: Optional info about the query performed (for logging)
        notes: Parts of the search that were left out, for the caller to put
            into its run log and manifest. The matches are still valid.
    """
    matches_by_partition: Dict[int, List[FileListMatch]] = field(default_factory=dict)
    total_matches: int = 0
    partitions_with_matches: List[int] = field(default_factory=list)
    query_info: Optional[str] = None
    notes: List[str] = field(default_factory=list)

    @property
    def is_multi_partition(self) -> bool:
        """Return True if matches span multiple partitions."""
        return len(self.partitions_with_matches) > 1

    @property
    def is_empty(self) -> bool:
        """Return True if no matches found."""
        return self.total_matches == 0

    def get_all_matches(self) -> List[FileListMatch]:
        """Return flat list of all matches across partitions."""
        all_matches = []
        for matches in self.matches_by_partition.values():
            all_matches.extend(matches)
        return all_matches

    def get_partition_summary(self) -> str:
        """Return human-readable summary of partition distribution."""
        if self.is_empty:
            return "No matches found"

        parts = []
        for part_idx in sorted(self.partitions_with_matches):
            count = len(self.matches_by_partition.get(part_idx, []))
            parts.append(f"partition {part_idx}: {count}")

        return f"{self.total_matches} matches ({', '.join(parts)})"


def glob_to_sql_like(glob_pattern: str) -> str:
    """
    Convert a glob pattern to SQL LIKE pattern.

    Handles common glob syntax:
    - * -> %
    - ? -> _
    - ** -> %
    - Escapes SQL special characters in literal parts

    Args:
        glob_pattern: Glob pattern (e.g., "Users/*/AppData/Local/Google/Chrome/*")

    Returns:
        SQL LIKE pattern (e.g., "Users/%/AppData/Local/Google/Chrome/%")

    Examples:
        >>> glob_to_sql_like("Users/*/AppData")
        'Users/%/AppData'
        >>> glob_to_sql_like("**/*.sqlite")
        '%/%.sqlite'
        >>> glob_to_sql_like("file_name.db")
        'file_name.db'
    """
    # Handle ** first (recursive match)
    pattern = glob_pattern.replace("**", "*")

    # Convert glob wildcards to SQL wildcards
    result = []
    i = 0
    while i < len(pattern):
        char = pattern[i]
        if char == '*':
            result.append('%')
        elif char == '?':
            result.append('_')
        elif char in ('%', '_'):
            # Escape SQL special characters in literal text
            result.append(f'\\{char}')
        else:
            result.append(char)
        i += 1

    return ''.join(result)


def _build_filename_clause(
    filename_patterns: List[str],
    params: List,
) -> str:
    """
    Build SQL clause for filename matching.

    Supports both exact matches and wildcard patterns.

    Raises:
        ValueError: For a pattern with ``%`` but no ``*`` or ``?``: an SQL
            ``LIKE`` pattern, which would be compared as an exact name and
            match nothing (#110).
    """
    if not filename_patterns:
        return ""

    clauses = []
    for pattern in filename_patterns:
        if '%' in pattern and '*' not in pattern and '?' not in pattern:
            raise ValueError(
                f"File name pattern {pattern!r} is an SQL LIKE pattern; "
                "file name patterns are exact names or globs (use '*' and '?')"
            )
        if '*' in pattern or '?' in pattern:
            # Wildcard pattern - use LIKE
            like_pattern = glob_to_sql_like(pattern)
            clauses.append("file_name LIKE ? ESCAPE '\\'")
            params.append(like_pattern)
        else:
            # Exact match (case-insensitive)
            clauses.append("LOWER(file_name) = LOWER(?)")
            params.append(pattern)

    return f"AND ({' OR '.join(clauses)})"


def _build_path_clause(
    path_patterns: List[str],
    params: List,
    patterns_are_like: bool = False,
) -> str:
    """
    Build SQL clause for path matching.

    Path patterns are SQL LIKE patterns (use % for wildcards). A pattern with
    ``*`` and no ``%`` is taken for a glob and converted, unless
    ``patterns_are_like``: then every pattern is used as given, so that a
    ``*`` in an escaped literal path stays a ``*`` (#109).
    """
    if not path_patterns:
        return ""

    clauses = []
    for pattern in path_patterns:
        # Path patterns are expected to be SQL LIKE format
        # Support both % (SQL style) and * (glob style)
        sql_pattern = pattern
        if not patterns_are_like and '*' in pattern and '%' not in pattern:
            sql_pattern = glob_to_sql_like(pattern)

        # Ensure patterns without a leading slash or wildcard still match
        # file_list paths that may have a leading / prefix.
        # E.g. pattern "Users/*/AppData/..." becomes "%Users/%/AppData/..."
        # to match "/Users/foo/AppData/..." in file_list.
        # Trade-off: theoretically could match "/OtherPrefix/Users/..." but
        # patterns from _patterns.py are specific enough that false positives
        # are negligible, and without this the extraction is completely broken.
        if sql_pattern and not sql_pattern.startswith('%') and not sql_pattern.startswith('/'):
            sql_pattern = '%' + sql_pattern

        clauses.append("file_path LIKE ? ESCAPE '\\'")
        params.append(sql_pattern)

    return f"AND ({' OR '.join(clauses)})"


def _build_extension_clause(
    extensions: List[str],
    params: List,
) -> str:
    """Build SQL clause for extension filtering."""
    if not extensions:
        return ""

    # Normalize extensions (ensure they start with .)
    normalized = []
    for ext in extensions:
        if not ext.startswith('.'):
            ext = '.' + ext
        normalized.append(ext.lower())

    placeholders = ', '.join(['?' for _ in normalized])
    params.extend(normalized)

    return f"AND LOWER(extension) IN ({placeholders})"


def discover_from_file_list(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    filename_patterns: Optional[List[str]] = None,
    path_patterns: Optional[List[str]] = None,
    extension_filter: Optional[List[str]] = None,
    exclude_deleted: bool = True,
    partition_filter: Optional[Set[int]] = None,
    path_patterns_are_like: bool = False,
    path_check: Optional[Callable[[str], bool]] = None,
    match_check: Optional[Callable[[FileListMatch], bool]] = None,
) -> FileListDiscoveryResult:
    """
    Query file_list for matching artifacts across ALL partitions.

    This function provides a fast, SQL-based alternative to filesystem walking
    that discovers files across all partitions in an E01 image.

    Args:
        evidence_conn: Evidence database connection
        evidence_id: Evidence ID for file_list records
        filename_patterns: Exact filenames or glob patterns to match
            Examples: ["History", "Cookies", "places.sqlite", "*.db"]
        path_patterns: SQL LIKE or glob patterns for path filtering
            Examples: ["%Chrome%", "%/Firefox/%", "Users/*/AppData/*"]
        extension_filter: Optional list of extensions to include
            Examples: [".sqlite", ".db", ".json"]
        exclude_deleted: If True (default), exclude deleted files
        partition_filter: If provided, only return matches from these partitions
        path_patterns_are_like: If True, path patterns are SQL LIKE patterns
            only (with ``ESCAPE '\\'``) and never converted from a glob. For
            patterns built from evidence paths with ``escape_like``, in which
            a ``*`` is part of a name (#109).
        path_check: If given, a row is only kept when its path passes this
            check: for what a ``LIKE`` pattern cannot say (that a root starts
            a folder name, #195). The result, its counts and its partitions
            hold only the rows kept; the log line gives the number left out,
            the debug log their paths.
        match_check: Like ``path_check``, for a check that needs the row: a
            folder that is searched on one partition only (#6). With both, a
            row must pass both.

    Returns:
        FileListDiscoveryResult with matches grouped by partition_index.
        An empty result means that no row matches.

    Raises:
        FileListQueryError: If a query fails. No partial result is returned.
        ValueError: If a file name pattern is an SQL ``LIKE`` pattern (``%``
            without ``*`` or ``?``). File name patterns are exact names or
            globs; such a pattern would match nothing.

    Any number of patterns is accepted. More than MAX_PATTERNS_PER_QUERY file
    name and path patterns together are spread over several queries; a row is
    returned once, and the result is then ordered by rowid.

    Examples:
        # Find all Chrome History files
        result = discover_from_file_list(
            conn, evidence_id,
            filename_patterns=["History"],
            path_patterns=["%Chrome%User Data%"],
        )

        # Find all SQLite databases in browser directories
        result = discover_from_file_list(
            conn, evidence_id,
            path_patterns=["%Chrome%", "%Firefox%", "%Edge%"],
            extension_filter=[".sqlite", ".db"],
        )
    """
    if filename_patterns is None and path_patterns is None and extension_filter is None:
        LOGGER.warning("discover_from_file_list called with no patterns - returning empty result")
        return FileListDiscoveryResult(query_info="No patterns specified")

    # SQLite limits the depth of an expression (1000 by default), and a list
    # of OR-ed patterns is one level per pattern. Many patterns are therefore
    # spread over several queries. With one chunk each, this is one query.
    filename_chunks, path_chunks = _chunk_pattern_lists(filename_patterns, path_patterns)
    query_count = len(filename_chunks) * len(path_chunks)

    query_info = f"filename={filename_patterns}, path={path_patterns}, ext={extension_filter}"

    # A row matches when it matches a file name pattern AND a path pattern, so
    # the union over all pairs of chunks is the result of the single query.
    rows_by_rowid: Dict[int, FileListMatch] = {}

    try:
        for filename_chunk in filename_chunks:
            for path_chunk in path_chunks:
                query, params = _build_discovery_query(
                    evidence_id,
                    filename_chunk,
                    path_chunk,
                    extension_filter,
                    exclude_deleted,
                    partition_filter,
                    path_patterns_are_like,
                )

                LOGGER.debug("file_list discovery query: %s", query)
                LOGGER.debug("file_list discovery params: %s", params)

                for row in evidence_conn.execute(query, params):
                    rowid = row[0]
                    # A row can match patterns of more than one chunk
                    if rowid not in rows_by_rowid:
                        rows_by_rowid[rowid] = _row_to_match(row)

    except sqlite3.Error as e:
        LOGGER.error("file_list query failed: %s", e)
        raise FileListQueryError(str(e)) from e

    if query_count > 1:
        # Several queries: order by rowid, so that the result does not depend
        # on how the patterns were spread over the queries.
        ordered = [rows_by_rowid[rowid] for rowid in sorted(rows_by_rowid)]
    else:
        # One query: keep the order SQLite returned
        ordered = list(rows_by_rowid.values())

    left_out = 0
    if path_check is not None or match_check is not None:
        kept = [
            match for match in ordered
            if (path_check is None or path_check(match.file_path))
            and (match_check is None or match_check(match))
        ]
        left_out = len(ordered) - len(kept)
        if left_out:
            kept_ids = {id(match) for match in kept}
            for match in ordered:
                if id(match) not in kept_ids:
                    LOGGER.debug("file_list discovery: left out by the path check: %s", match.file_path)
        ordered = kept

    matches_by_partition: Dict[int, List[FileListMatch]] = {}
    for match in ordered:
        matches_by_partition.setdefault(match.partition_index, []).append(match)

    # Build result
    partitions_with_matches = sorted(matches_by_partition.keys())

    result = FileListDiscoveryResult(
        matches_by_partition=matches_by_partition,
        total_matches=len(ordered),
        partitions_with_matches=partitions_with_matches,
        query_info=query_info,
    )

    LOGGER.info(
        "file_list discovery: %d matches across %d partition(s) (%d quer%s)%s",
        len(ordered),
        len(partitions_with_matches),
        query_count,
        "y" if query_count == 1 else "ies",
        f"; {left_out:d} left out by the path check" if left_out else "",
    )

    return result


# States of a path in the file list (``listed_file_states``)
LISTED = "listed"
LISTED_DELETED = "deleted"


def _listing_key(path: str) -> str:
    """Key under which a file list path and an evidence path are compared.

    ``/`` between parts and a leading ``/`` (as ``fls`` writes), ``.`` and
    ``..`` parts resolved, and lower case: NTFS, FAT and APFS (by default)
    ignore case, and the folder part of an extractor's path can come from a
    search pattern. ``lower()``, not ``casefold()``, as in
    ``listed_file_copy._destination``.
    """
    return _normalized_path(path).lower()


def _normalized_path(path: str) -> str:
    """Evidence path with ``/`` between parts, a leading ``/`` and no ``.``
    or ``..`` parts; the case is kept."""
    return posixpath.normpath(normalize_evidence_path(str(path)))


def _file_name(path: str) -> str:
    """Last part of an evidence path, in the case it is given."""
    return _normalized_path(path).rsplit("/", 1)[-1]


def _is_sqlite_text(text: str) -> bool:
    """True if ``text`` can be bound as an SQLite text parameter (UTF-8)."""
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def same_listed_partition(
    row_partition: int, partition_index: Optional[int], directory_evidence: bool
) -> bool:
    """True if a file list row (partition as ``_row_to_match`` gives it) is on
    ``partition_index``. On directory evidence every row without a partition
    number (NULL, 0, -1) describes the one filesystem (see
    ``is_on_open_filesystem``).

    For an extractor that pairs file list rows with each other, for example
    the log files of a database with the database (IE/Edge WebCache, #163):
    ``directory_evidence`` is ``get_ewf_paths_from_evidence_fs(fs) is None``.
    On an image, 0 and -1 are two partition numbers."""
    wanted = 0 if partition_index is None else partition_index
    if directory_evidence and wanted <= 0:
        return row_partition <= 0
    return row_partition == wanted


def listed_file_states(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    partition_index: Optional[int],
    paths: Sequence[str],
    *,
    directory_evidence: bool = False,
) -> Dict[str, str]:
    """
    Look up evidence paths in the file list, deleted rows included.

    For a file that could not be read, this tells whether the file list has
    it: then it is on the evidence, also when its path cannot be opened
    (#135). Rows are found by their exact file name (the ``file_name``
    index, one query for up to MAX_PATTERNS_PER_QUERY names); folder and
    name are then compared without case, see ``_listing_key``. A row counts
    only on ``partition_index``, with NULL read as 0 as discovery reads it,
    and on directory evidence every row without a partition number.

    Args:
        evidence_conn: Evidence database connection
        evidence_id: Evidence ID of the file list rows
        partition_index: Partition of the files
        paths: Evidence paths, as the extractor reads them
        directory_evidence: The evidence has no EWF paths

    Returns:
        For each path that the file list has: ``LISTED`` if a row of it is
        not deleted, else ``LISTED_DELETED``. A path without a row is not in
        the result.

    Raises:
        FileListQueryError: If a query fails. No partial result is returned.
    """
    wanted: Dict[str, List[str]] = {}
    for path in paths:
        wanted.setdefault(_listing_key(path), []).append(path)
    # The file list has the name as it is on the disk. The name as given and
    # its lower-case form are looked up; another case of a name is not found.
    # A name that SQLite cannot take as text (a lone surrogate from a path
    # that is not valid UTF-8) cannot be in the file list: it is not looked
    # up, and its path is not listed.
    lookup_names = sorted({
        name
        for path in paths
        for name in (_file_name(path), _file_name(path).lower())
        if name and _is_sqlite_text(name)
    })

    states: Dict[str, str] = {}
    try:
        for start in range(0, len(lookup_names), MAX_PATTERNS_PER_QUERY):
            chunk = lookup_names[start:start + MAX_PATTERNS_PER_QUERY]
            placeholders = ", ".join("?" for _ in chunk)
            # "+evidence_id" keeps SQLite from reading every row of the
            # evidence through its evidence_id indexes: the file_name index
            # finds the few rows of these names. The result does not depend
            # on the order of the rows.
            query = (
                f"SELECT {_MATCH_COLUMNS} FROM file_list"
                f" WHERE +evidence_id = ? AND file_name IN ({placeholders})"
            )
            for row in evidence_conn.execute(query, [evidence_id, *chunk]):
                match = _row_to_match(row)
                if not same_listed_partition(
                    match.partition_index, partition_index, directory_evidence
                ):
                    continue
                for path in wanted.get(_listing_key(match.file_path), []):
                    if not match.deleted:
                        states[path] = LISTED
                    else:
                        states.setdefault(path, LISTED_DELETED)
    except sqlite3.Error as e:
        LOGGER.error("file_list query failed: %s", e)
        raise FileListQueryError(str(e)) from e
    return states


def listed_live_rows(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    partition_index: Optional[int],
    paths: Sequence[str],
    *,
    directory_evidence: bool = False,
) -> Dict[str, FileListMatch]:
    """
    The file list row of evidence paths that an extractor worked out itself,
    for a read by the metadata address of the row (#227).

    For a file that is read without a row at hand, such as the ``-wal`` of a
    database (``sqlite_companions``). A path gets its row only if the file
    list has exactly one row of it that is not deleted, on
    ``partition_index`` (as ``listed_file_states`` takes a partition), with
    folder and name written as in the path: two names that differ only in
    case are two files, and each is read by its own row. A path that differs
    from every row in case, or that has two such rows, gets none and is read
    by its path.

    Args:
        evidence_conn: Evidence database connection
        evidence_id: Evidence ID of the file list rows
        partition_index: Partition of the files
        paths: Evidence paths, as the extractor reads them
        directory_evidence: The evidence has no EWF paths

    Returns:
        Path (as given) -> its row. A path without exactly one row is not in
        the result.

    Raises:
        FileListQueryError: If a query fails. No partial result is returned.
    """
    wanted: Dict[str, List[str]] = {}
    for path in paths:
        wanted.setdefault(_normalized_path(path), []).append(path)
    lookup_names = sorted({
        name for name in (_file_name(path) for path in paths)
        if name and _is_sqlite_text(name)
    })

    found: Dict[str, List[FileListMatch]] = {}
    try:
        for start in range(0, len(lookup_names), MAX_PATTERNS_PER_QUERY):
            chunk = lookup_names[start:start + MAX_PATTERNS_PER_QUERY]
            placeholders = ", ".join("?" for _ in chunk)
            # "+evidence_id": see listed_file_states
            query = (
                f"SELECT {_MATCH_COLUMNS} FROM file_list"
                f" WHERE +evidence_id = ? AND file_name IN ({placeholders})"
            )
            for row in evidence_conn.execute(query, [evidence_id, *chunk]):
                match = _row_to_match(row)
                if match.deleted or not same_listed_partition(
                    match.partition_index, partition_index, directory_evidence
                ):
                    continue
                for path in wanted.get(_normalized_path(match.file_path), []):
                    found.setdefault(path, []).append(match)
    except sqlite3.Error as e:
        LOGGER.error("file_list query failed: %s", e)
        raise FileListQueryError(str(e)) from e
    return {path: rows[0] for path, rows in found.items() if len(rows) == 1}


# The letters that The Sleuth Kit takes as equal when it resolves a path
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def same_listed_path(first: str, second: str) -> bool:
    """True if two evidence paths are the same path, written the same way
    (``/`` or ``\\`` between parts and a leading ``/`` make no difference)."""
    return _normalized_path(first) == _normalized_path(second)


def listed_other_case_rows(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    partition_index: Optional[int],
    path: str,
    *,
    directory_evidence: bool = False,
) -> List[FileListMatch]:
    """
    The rows of the file list, not deleted, whose path differs from ``path``
    only in the case of its letters (#227).

    For a file that was read by a path the file list does not have as
    written (``listed_live_rows`` gave no row): The Sleuth Kit resolves a
    path without regard to the case of the ASCII letters, so the file that
    was read is one of these rows. The caller decides whether it is the file
    it meant (``sqlite_companions``).

    No index compares names without case: the query reads every row of the
    evidence. It is meant for the rare read above, not for every file.

    Args:
        evidence_conn: Evidence database connection
        evidence_id: Evidence ID of the file list rows
        partition_index: Partition of the file
        path: Evidence path, as the extractor read it
        directory_evidence: The evidence has no EWF paths

    Raises:
        FileListQueryError: If the query fails.
    """
    wanted = _normalized_path(path)
    name = _file_name(path)
    if not name or not _is_sqlite_text(name):
        return []
    key = wanted.translate(_ASCII_LOWER)
    rows: List[FileListMatch] = []
    try:
        # "+evidence_id": see listed_file_states. NOCASE folds the ASCII
        # letters only, as The Sleuth Kit does.
        query = (
            f"SELECT {_MATCH_COLUMNS} FROM file_list"
            " WHERE +evidence_id = ? AND file_name = ? COLLATE NOCASE"
        )
        for row in evidence_conn.execute(query, [evidence_id, name]):
            match = _row_to_match(row)
            if match.deleted or not same_listed_partition(
                match.partition_index, partition_index, directory_evidence
            ):
                continue
            listed = _normalized_path(match.file_path)
            if listed != wanted and listed.translate(_ASCII_LOWER) == key:
                rows.append(match)
    except sqlite3.Error as e:
        LOGGER.error("file_list query failed: %s", e)
        raise FileListQueryError(str(e)) from e
    return rows


def _may_hold_data(match: FileListMatch) -> bool:
    """A deleted row whose metadata record can hold data of its own: it has a
    metadata address other than 0 and is not listed with size 0 (the rule of
    Firefox Cache, #121)."""
    return match.inode not in (None, 0) and match.size_bytes != 0


def one_row_per_path(
    result: FileListDiscoveryResult,
    wanted: Optional[Callable[[FileListMatch], bool]] = None,
) -> FileListDiscoveryResult:
    """
    Keep one row per path and partition, for an extractor that includes
    deleted rows (#159).

    The file list holds a live file and a deleted entry with the same path as
    two rows, and deleted entries of one path with different metadata
    addresses as several rows. A deleted row is read by its path (it has no
    ``listed_address``, #227), and read by path all of them give one file:
    the live one when the path has one. Per path and partition (folder and name
    compared without case, as ``listed_file_states`` compares them) this
    keeps the live rows (a file system that tells case apart can have two),
    or one deleted row when the path has no live row: the first by
    ``(no data, metadata address)``, so the choice does not depend on the
    order of the query. Which deleted entry a read by path gives is up to
    SleuthKit.

    A row left out gets a note (``notes`` of the result, for
    ``record_discovery_notes``, which makes the run ``partial``) with its
    path, partition and metadata address when it names data that was not
    read. No note for a row that names the same metadata record as a kept
    row (that record was read) or that has no metadata address or size 0
    (nothing to read).

    An extractor that reads a deleted file by its metadata address (Firefox
    Cache with icat, #121) needs every row and does not call this.

    Args:
        result: Result of ``discover_from_file_list``
        wanted: The extractor's own selection of the rows; a row it does not
            want is dropped first, without a note

    Returns:
        A result with the kept rows in their order, the notes of the given
        result and the notes of the rows left out, ordered by partition, path
        and metadata address. The given result is unchanged.
    """
    groups: Dict[Tuple[int, str], List[FileListMatch]] = {}
    for match in result.get_all_matches():
        if wanted is not None and not wanted(match):
            continue
        key = (match.partition_index, _listing_key(match.file_path))
        groups.setdefault(key, []).append(match)

    kept_ids: Set[int] = set()
    notes = list(result.notes)
    for key in sorted(groups):
        rows = groups[key]
        # Every live row stays: on a file system that tells case apart, two
        # live names that differ only in case are two files
        live = [m for m in rows if not m.deleted]
        if live:
            keep = live
            heading = "Deleted file not read"
            reason = (
                "a file that is not deleted has the same path, and this "
                "extractor reads files by their path"
            )
        else:
            keep = [min(rows, key=lambda m: (not _may_hold_data(m), m.inode or 0, m.file_path))]
            # The entry named may be the one SleuthKit gives for the path
            heading = "Deleted entry not read separately"
            reason = (
                "the path has several deleted entries, and this extractor reads "
                "files by their path: one of them is read (SleuthKit chooses which)"
            )
        kept_ids.update(id(m) for m in keep)
        kept_records = {m.inode for m in keep}
        left_out = sorted(
            (m for m in rows if id(m) not in kept_ids),
            key=lambda m: (m.inode is None, m.inode or 0, m.file_path),
        )
        for match in left_out:
            if not _may_hold_data(match) or match.inode in kept_records:
                continue
            notes.append(
                f"{heading}: {match.file_path} (partition "
                f"{match.partition_index:d}, metadata address {match.inode:d}): {reason}"
            )

    matches_by_partition: Dict[int, List[FileListMatch]] = {}
    for partition_index, matches in result.matches_by_partition.items():
        kept = [m for m in matches if id(m) in kept_ids]
        if kept:
            matches_by_partition[partition_index] = kept
    return replace(
        result,
        matches_by_partition=matches_by_partition,
        total_matches=sum(len(m) for m in matches_by_partition.values()),
        partitions_with_matches=sorted(matches_by_partition),
        notes=notes,
    )


def discover_root_globs(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
    glob_patterns: Sequence[str],
    exclude_deleted: bool = True,
) -> List[Tuple[str, FileListMatch]]:
    """
    Find the files of ALL partitions that match glob patterns which start at
    the filesystem root.

    For extractors whose files are at fixed places below the root, such as
    ``Windows/System32/config/SYSTEM`` or ``Users/*/NTUSER.DAT`` (#93). The
    path patterns of ``discover_from_file_list`` match anywhere in a path;
    here a pattern is compared with the whole path, segment by segment:

    - a pattern and a path match only with the same number of segments, so
      ``Windows/System32/config/SYSTEM`` does not match
      ``Windows.old/Windows/System32/config/SYSTEM``;
    - ``*`` and ``?`` match inside one segment; ``**`` and character classes
      (``[...]``) are not supported, a pattern with one of them is refused;
    - the comparison ignores case, also on a case-sensitive filesystem.

    The comparison is ``path_utils.glob_pattern_to_regex``, the glob rules
    of the shared path helpers.

    Args:
        evidence_conn: Evidence database connection
        evidence_id: Evidence ID for file_list records
        glob_patterns: Patterns relative to the filesystem root, with ``/``
            between segments and no leading ``/``
        exclude_deleted: If True (default), exclude deleted files

    Returns:
        ``(pattern, match)`` pairs ordered by partition, then path. A file is
        returned once, with the first pattern that matches it. Empty if no
        row matches.

    Raises:
        FileListQueryError: If the query fails.
        ValueError: If a pattern is empty, has an empty segment, a ``[`` or
            a ``**``, or its last segment is an SQL ``LIKE`` pattern (see
            ``discover_from_file_list``).
    """
    compiled: List[Tuple[str, "re.Pattern[str]"]] = []
    for pattern in glob_patterns:
        if not pattern or not all(pattern.strip("/").split("/")):
            raise ValueError(f"Root glob pattern {pattern!r} has an empty segment")
        if "[" in pattern:
            # The file list query would compare it as a literal character,
            # the comparison below as a character class
            raise ValueError(
                f"Root glob pattern {pattern!r} has a '[': character classes are not supported"
            )
        if "**" in pattern:
            # It would match across segments
            raise ValueError(
                f"Root glob pattern {pattern!r} has a '**': recursive wildcards are not supported"
            )
        compiled.append((pattern, glob_pattern_to_regex(pattern.strip("/"))))
    if not compiled:
        return []

    # One query for all patterns. It is broader than the patterns (a LIKE
    # pattern is not bound to segments, and every file name is combined with
    # every path), so each row is compared with the patterns afterwards.
    filename_patterns = list(dict.fromkeys(
        pattern.strip("/").split("/")[-1] for pattern, _ in compiled
    ))
    path_patterns = list(dict.fromkeys(
        "%" + glob_to_sql_like(pattern.strip("/")) for pattern, _ in compiled
    ))
    result = discover_from_file_list(
        evidence_conn,
        evidence_id,
        filename_patterns=filename_patterns,
        path_patterns=path_patterns,
        exclude_deleted=exclude_deleted,
    )

    found: List[Tuple[str, FileListMatch]] = []
    for match in result.get_all_matches():
        path = match.file_path.strip("/")
        for pattern, regex in compiled:
            if regex.fullmatch(path):
                found.append((pattern, match))
                break

    found.sort(key=lambda pair: (pair[1].partition_index, pair[1].file_path))
    return found


def _chunk_pattern_lists(
    filename_patterns: Optional[List[str]],
    path_patterns: Optional[List[str]],
) -> Tuple[List[Optional[List[str]]], List[Optional[List[str]]]]:
    """
    Split the patterns so that no query has more than MAX_PATTERNS_PER_QUERY.

    Every file name chunk is combined with every path chunk, so a file name
    chunk and a path chunk together stay within the limit. With both kinds,
    file name patterns get at most half of it. No patterns of a kind give one
    part without a clause (``None``).
    """
    if filename_patterns and path_patterns:
        filename_size = min(len(filename_patterns), max(1, MAX_PATTERNS_PER_QUERY // 2))
    else:
        filename_size = max(1, MAX_PATTERNS_PER_QUERY)
    path_size = max(1, MAX_PATTERNS_PER_QUERY - (filename_size if filename_patterns else 0))
    return _chunk_patterns(filename_patterns, filename_size), _chunk_patterns(path_patterns, path_size)


def _chunk_patterns(patterns: Optional[List[str]], size: int) -> List[Optional[List[str]]]:
    """Split a pattern list into parts of at most ``size``; no patterns give ``[None]``."""
    if not patterns:
        return [None]
    return [patterns[start:start + size] for start in range(0, len(patterns), size)]


def _build_discovery_query(
    evidence_id: int,
    filename_patterns: Optional[List[str]],
    path_patterns: Optional[List[str]],
    extension_filter: Optional[List[str]],
    exclude_deleted: bool,
    partition_filter: Optional[Set[int]],
    path_patterns_are_like: bool = False,
) -> Tuple[str, List]:
    """Build one file_list query and its parameters."""
    params: List = [evidence_id]

    query_parts = [
        f"SELECT {_MATCH_COLUMNS}",
        "FROM file_list",
        "WHERE evidence_id = ?",
    ]

    # SQLite normally tests the conditions of a row in the order they are written. The
    # path patterns are the most expensive (one LIKE each), so they come last:
    # they are only tested on the rows whose file name and extension match.
    # A search by extension alone with many path patterns took seconds on a
    # large file list with the path clause before the extension clause (#136).

    # Add filename clause
    if filename_patterns:
        query_parts.append(_build_filename_clause(filename_patterns, params))

    # Add extension clause
    if extension_filter:
        query_parts.append(_build_extension_clause(extension_filter, params))

    # Add path clause
    if path_patterns:
        query_parts.append(_build_path_clause(path_patterns, params, path_patterns_are_like))

    # Exclude deleted files
    if exclude_deleted:
        query_parts.append("AND COALESCE(deleted, 0) = 0")

    # Partition filter
    if partition_filter:
        placeholders = ', '.join(['?' for _ in partition_filter])
        query_parts.append(f"AND partition_index IN ({placeholders})")
        params.extend(sorted(partition_filter))

    return '\n'.join(query_parts), params


# The columns of a file list query whose rows ``_row_to_match`` reads
_MATCH_COLUMNS = (
    "rowid, file_path, file_name, partition_index, inode, size_bytes, extension,"
    " deleted, metadata, import_source"
)

def _row_to_match(row) -> FileListMatch:
    """Convert a row of a file list query (``_MATCH_COLUMNS``) to a FileListMatch."""
    file_path = row[1] or ""
    file_name = row[2] or ""
    partition_index = row[3]
    inode = row[4]
    size_bytes = row[5]
    extension = row[6]
    deleted_flag = bool(row[7]) if row[7] else False
    realloc_flag = _is_realloc(row[8])

    # The address a read may use (#224, #227), from the columns as they are
    # stored: a row without a partition number (NULL) counts as partition 0
    # below, and must not get an address by that
    listed_address = listed_metadata_address(inode, row[9], partition_index, deleted=deleted_flag)

    # Handle None partition_index (legacy data)
    if partition_index is None:
        partition_index = 0
    else:
        try:
            partition_index = int(partition_index)
        except (TypeError, ValueError):
            partition_index = 0

    # Parse inode - may be integer or NTFS MFT format like "3869-128-4"
    parsed_inode = None
    if inode is not None:
        try:
            parsed_inode = int(inode)
        except (TypeError, ValueError):
            # NTFS MFT format: "MFT_RECORD-ATTRIBUTE_TYPE-ATTRIBUTE_ID"
            # Extract MFT record number (first component)
            if isinstance(inode, str) and '-' in inode:
                try:
                    parsed_inode = int(inode.split('-')[0])
                except (ValueError, IndexError):
                    parsed_inode = None

    # Parse size_bytes
    parsed_size = None
    if size_bytes is not None:
        try:
            parsed_size = int(size_bytes)
        except (TypeError, ValueError):
            pass

    return FileListMatch(
        file_path=file_path,
        file_name=file_name,
        partition_index=partition_index,
        inode=parsed_inode,
        size_bytes=parsed_size,
        extension=extension,
        deleted=deleted_flag,
        realloc=realloc_flag,
        listed_address=listed_address,
        listed_inode=inode if isinstance(inode, str) else None,
    )


def get_ewf_paths_from_evidence_fs(evidence_fs) -> Optional[List[Path]]:
    """
    Extract EWF paths from an evidence filesystem object.

    Args:
        evidence_fs: Evidence filesystem (PyEwfTskFS or similar)

    Returns:
        List of EWF segment paths, or None if not an EWF-backed filesystem.
        A ``source_path`` that is a folder is never an EWF image, whatever
        its name: directory evidence (``MountedFS``) has its folder there,
        and a folder named like ``case.E01`` used to count as an image (#118).
    """
    # Try ewf_paths attribute (PyEwfTskFS)
    ewf_paths = getattr(evidence_fs, 'ewf_paths', None)
    if ewf_paths:
        return list(ewf_paths)

    # Try source_path attribute
    source_path = getattr(evidence_fs, 'source_path', None)
    if source_path:
        source = Path(source_path)
        if is_ewf_first_segment(source) and not source.is_dir():
            return [source]

    return None


def get_open_partition_index(evidence_fs) -> int:
    """
    Partition index of the open evidence filesystem.

    Directory evidence (``MountedFS``) is one filesystem without a partition
    number; it gives 0.
    """
    index = getattr(evidence_fs, "partition_index", 0)
    if isinstance(index, bool) or not isinstance(index, int):
        return 0
    return index


def is_on_open_filesystem(evidence_fs, partition_index: Optional[int]) -> bool:
    """
    Return True if the file list rows of ``partition_index`` are files of the
    open evidence filesystem itself.

    That holds for:

    - ``None``: the files were found by a search of the open filesystem, not
      through the file list;
    - the open filesystem's own partition index;
    - on evidence without EWF paths (directory evidence), rows without a
      partition number (-1, and 0 for rows from older versions). Such evidence
      is one filesystem, and a file list imported without a partition column
      describes it.

    On an EWF image a row without a partition number is not matched to the
    open partition here; the extractors open it as before.
    """
    if partition_index is None:
        return True
    if partition_index == get_open_partition_index(evidence_fs):
        return True
    if get_ewf_paths_from_evidence_fs(evidence_fs) is None:
        return partition_index <= 0
    return False


def unreadable_partition_reason(evidence_fs, partition_index: Optional[int]) -> Optional[str]:
    """
    Return why the files that the file list gives for ``partition_index``
    cannot be read, or None if they can.

    Evidence without EWF paths is one filesystem, and no other partition of it
    can be opened. Rows with another partition number must then be skipped
    (see ``record_skipped_partition``). Their paths must never be read from
    the open filesystem: a file with the same path there would be copied and
    recorded for a partition it was not read from.

    On an EWF image this returns None: the partition is opened by the caller,
    which handles a failure to open it. ``open_listed_partition`` does both and
    is what new callers should use.
    """
    if is_on_open_filesystem(evidence_fs, partition_index):
        return None
    if get_ewf_paths_from_evidence_fs(evidence_fs) is None:
        return NO_EWF_PATHS_REASON
    return None


def record_skipped_partition(
    manifest_data: Dict[str, Any],
    callbacks,
    partition_index: Optional[int],
    paths: Sequence[str],
    reason: str,
    artifact: str = "file",
) -> str:
    """
    Record that the files found on a partition were not copied.

    Writes a warning to the run log and adds to the manifest:

    - a note with the number of files, the partition and the reason;
    - one ``skipped_files`` entry per path;
    - status ``partial``, if the status was ``ok``.

    The partition is taken out of the manifest's ``partitions_scanned`` list,
    if it has one: extractors fill that list from discovery, before they know
    which partitions can be read.

    Args:
        manifest_data: Manifest of the run
        callbacks: Extractor callbacks (``on_log``)
        partition_index: Partition the file list gives for the files
        paths: Paths of the files that were not copied
        reason: Why they were not copied
        artifact: What the files are, for the note (e.g. "cookie database")

    Returns:
        The note
    """
    note = (
        f"Skipped {len(paths)} {artifact}(s) on partition {partition_index}: {reason}"
    )
    # The reason can hold a partition name from the disk (#111)
    log_line = (
        f"Skipped {len(paths)} {artifact}(s) on partition {partition_index}: "
        f"{log_safe(reason, EVIDENCE_TEXT_LIMIT)}"
    )
    callbacks.on_log(log_line, "warning")
    LOGGER.warning(log_line)

    manifest_data.setdefault("notes", []).append(note)
    skipped_files = manifest_data.setdefault("skipped_files", [])
    for path in paths:
        skipped_files.append({
            "logical_path": path,
            "partition_index": partition_index,
            "reason": reason,
        })
    if manifest_data.get("status") == "ok":
        manifest_data["status"] = "partial"

    partitions_scanned = manifest_data.get("partitions_scanned")
    if isinstance(partitions_scanned, list) and partition_index in partitions_scanned:
        manifest_data["partitions_scanned"] = [
            listed for listed in partitions_scanned if listed != partition_index
        ]

    return note


def record_discovery_notes(
    manifest_data: Dict[str, Any],
    callbacks,
    notes: Sequence[str],
) -> List[str]:
    """
    Record the parts of a file list search that were left out
    (``FileListDiscoveryResult.notes``), for example an embedded Chromium
    root whose path is too long for a query (#109).

    For each note that the manifest does not have yet:

    - a warning in the run log;
    - the note in the manifest;
    - status ``partial``, if the status was ``ok``.

    A note that the manifest already has is not added again: an extractor
    that searches for several artifacts gets the same note from each search.
    The search itself has written the note to the application log.

    Args:
        manifest_data: Manifest of the run (or a record with ``status`` and
            ``notes`` that becomes the manifest)
        callbacks: Extractor callbacks (``on_log``)
        notes: Notes of the search

    Returns:
        The notes that were added
    """
    recorded = manifest_data.setdefault("notes", [])
    added: List[str] = []
    for note in notes:
        if note in recorded:
            continue
        # The note can hold a path from the evidence (#111)
        callbacks.on_log(log_safe(note, EVIDENCE_TEXT_LIMIT), "warning")
        recorded.append(note)
        added.append(note)
    if added and manifest_data.get("status") == "ok":
        manifest_data["status"] = "partial"
    return added


def record_failed_copy(
    manifest_data: Dict[str, Any],
    callbacks,
    path: str,
    partition_index: Optional[int],
    error: Any,
    *,
    message: str = "Failed to copy",
) -> str:
    """
    Record that a file found through the file list could not be copied.

    ``message`` starts the note and the log line, before the path; a caller
    for a file that was read but could not be used gives its own words.

    Writes a warning to the run log, adds a note to the manifest and sets the
    status to ``partial``, if it was ``ok``. A run with files that were not
    copied must not end with ``ok`` and no note (#90). The caller keeps the
    manifest entry of the file (``copy_status: error``) and reports the
    failure to the statistics.

    Returns:
        The note
    """
    note = f"{message} {path} (partition {partition_index}): {error}"
    # Path and error text come from the evidence (#111)
    log_line = (
        f"{message} {log_safe(path, EVIDENCE_TEXT_LIMIT)} (partition {partition_index}): "
        f"{log_safe(error, EVIDENCE_TEXT_LIMIT)}"
    )
    callbacks.on_log(log_line, "warning")
    LOGGER.warning(log_line)
    manifest_data.setdefault("notes", []).append(note)
    if manifest_data.get("status") == "ok":
        manifest_data["status"] = "partial"
    return note


def record_failed_copies(
    manifest_data: Dict[str, Any],
    callbacks,
    partition_index: Optional[int],
    paths: Sequence[str],
    reason: str,
    artifact: str = "file",
    reasons: Optional[Sequence[str]] = None,
) -> Optional[str]:
    """
    Record that several files found through the file list on one partition
    could not be copied, with one note for the partition.

    Like ``record_failed_copy``, but with one note for all of them, so that a
    partition with thousands of such files does not give thousands of notes:

    - a warning in the run log and a note with the number of files;
    - one ``failed_files`` entry per path (``logical_path``,
      ``partition_index``, ``reason``); ``reasons``, if given, has the reason
      of each path (same length as ``paths``), and ``reason`` is then the
      text of the note;
    - status ``partial``, if the status was ``ok``.

    The caller reports the count to the statistics.

    Returns:
        The note, or None if there are no paths
    """
    if not paths:
        return None
    if reasons is not None and len(reasons) != len(paths):
        raise ValueError("reasons must have one entry per path")
    note = (
        f"Failed to copy {len(paths)} {artifact}(s) on partition {partition_index}: {reason}"
    )
    log_line = (
        f"Failed to copy {len(paths)} {artifact}(s) on partition {partition_index}: "
        f"{log_safe(reason, EVIDENCE_TEXT_LIMIT)}"
    )
    callbacks.on_log(log_line, "warning")
    LOGGER.warning(log_line)

    manifest_data.setdefault("notes", []).append(note)
    failed_files = manifest_data.setdefault("failed_files", [])
    for index, path in enumerate(paths):
        failed_files.append({
            "logical_path": path,
            "partition_index": partition_index,
            "reason": reasons[index] if reasons is not None else reason,
        })
    if manifest_data.get("status") == "ok":
        manifest_data["status"] = "partial"
    return note


def abort_extraction(
    manifest_data: Dict[str, Any],
    output_dir: Path,
    callbacks,
    *,
    extractor_name: str,
    evidence_id: int,
    error: str,
    message: str,
    collector=None,
    manifest_path: Optional[Path] = None,
    exc_info: Optional[BaseException] = None,
) -> bool:
    """
    End an extraction run with status ``error``.

    Reports the error to the run log (``callbacks.on_error``), sets the
    manifest status to ``error``, adds the message to the manifest notes,
    writes the manifest and finishes the statistics run with ``error``.

    Args:
        manifest_data: Manifest of the run
        output_dir: Output folder of the run
        callbacks: Extractor callbacks (``on_error``)
        extractor_name: Name of the extractor, for the statistics
        evidence_id: Evidence ID, for the statistics
        error: Short title of the error
        message: What failed, for the run log and the manifest
        collector: Statistics collector the run was started on, or None
        manifest_path: Where the manifest is written; default
            ``output_dir / "manifest.json"``
        exc_info: The exception that ended the run, if its traceback is
            wanted: it goes to the application log with the message, not
            into the message (``processing.log``)

    Returns:
        False, the result of a failed ``run_extraction``
    """
    callbacks.on_error(error, message)
    LOGGER.error("%s: %s", extractor_name, message, exc_info=exc_info)

    manifest_data["status"] = "error"
    manifest_data.setdefault("notes", []).append(message)

    if manifest_path is None:
        manifest_path = Path(output_dir) / "manifest.json"
    try:
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_text(json.dumps(manifest_data, indent=2, default=str))
    finally:
        # Also when the manifest cannot be written: the run must not stay open
        if collector:
            collector.finish_run(evidence_id, extractor_name, status="error")

    return False


def abort_on_file_list_error(
    exc: FileListError,
    artifact: str,
    manifest_data: Dict[str, Any],
    output_dir: Path,
    callbacks,
    *,
    extractor_name: str,
    evidence_id: int,
    collector=None,
    manifest_path: Optional[Path] = None,
) -> bool:
    """
    End an extraction run because the file list cannot be used: the evidence
    has none (``FileListMissingError``) or a query of it failed
    (``FileListQueryError``).

    For a missing file list the run log and the manifest ask for the File
    List extractor (``FILE_LIST_REQUIRED_MESSAGE``). For a failed query they
    name the database error, so that it is not taken for a missing file list.
    See ``abort_extraction`` for what is written.

    Args:
        exc: The error raised by the file list helper
        artifact: What was searched, for the message of a failed query
            (e.g. "history databases")

    Returns:
        False, the result of a failed ``run_extraction``

    An extractor ends a run whose discovery raised with
    ``abort_on_discovery_error``, which calls this for a ``FileListError``.
    """
    return abort_extraction(
        manifest_data,
        output_dir,
        callbacks,
        extractor_name=extractor_name,
        evidence_id=evidence_id,
        error=file_list_error_title(exc),
        message=file_list_error_message(exc, artifact),
        collector=collector,
        manifest_path=manifest_path,
    )


def abort_on_discovery_error(
    exc: Exception,
    artifact: str,
    manifest_data: Dict[str, Any],
    output_dir: Path,
    callbacks,
    *,
    extractor_name: str,
    evidence_id: int,
    collector=None,
    manifest_path: Optional[Path] = None,
) -> bool:
    """
    End an extraction run because its discovery step raised (#153).

    Which files exist is unknown, so the run ends with status ``error``,
    whatever the exception: a manifest of this run, the statistics run
    finished. Without it an exception that is not a ``FileListError`` (an
    error of the program) left ``run_extraction`` without a manifest, with
    the statistics run ``running`` and the manifest of an earlier run taken
    for this one.

    - A ``FileListError`` ends the run as ``abort_on_file_list_error`` does,
      with its own message (no file list, or the database error).
    - Any other exception ends it with ``discovery_error_message`` (its type
      and text, in the run log and the manifest); the traceback goes to the
      application log with ``exc_info``, not into the message.

    Catch ``Exception`` around the discovery step only, not around the copy
    of the files: a file that cannot be copied makes the run ``partial``
    (``record_failed_copy``), a partition that cannot be read is skipped
    (``record_skipped_partition``). A cancel is no exception: the discovery
    returns, and the run ends ``cancelled``.

    Args:
        exc: The exception the discovery step raised
        artifact: What was searched, for the message (e.g.
            "history databases")

    See ``abort_extraction`` for the other arguments and what is written.

    Returns:
        False, the result of a failed ``run_extraction``

    Example:
        try:
            files = self._discover_files_multi_partition(...)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "history databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )
    """
    if isinstance(exc, FileListError):
        return abort_on_file_list_error(
            exc, artifact, manifest_data, output_dir, callbacks,
            extractor_name=extractor_name, evidence_id=evidence_id,
            collector=collector, manifest_path=manifest_path,
        )
    return abort_extraction(
        manifest_data,
        output_dir,
        callbacks,
        extractor_name=extractor_name,
        evidence_id=evidence_id,
        error=FILE_LIST_ERROR_TITLE,
        message=discovery_error_message(exc, artifact),
        collector=collector,
        manifest_path=manifest_path,
        exc_info=exc,
    )


def discovery_error_message(exc: BaseException, artifact: str) -> str:
    """
    Message for a run that ends because its discovery step raised.

    A ``FileListError`` gets ``file_list_error_message``. Any other exception
    is named with its type and text, for example ``File list discovery for
    cookie databases failed (KeyError): 'browser'``; its traceback is not
    part of the message.

    For extractors that write their manifest in their own way and cannot use
    ``abort_on_discovery_error``; their title is ``file_list_error_title``.
    """
    if isinstance(exc, FileListError):
        return file_list_error_message(exc, artifact)
    return f"File list discovery for {artifact} failed ({type(exc).__name__}): {exc}"


def file_list_error_title(exc: BaseException) -> str:
    """
    Short title of the error for a run that ends because the file list cannot
    be used: ``FILE_LIST_REQUIRED_TITLE`` for a missing file list,
    ``FILE_LIST_ERROR_TITLE`` for a failed query.

    For extractors that write their manifest in their own way and cannot use
    ``abort_on_file_list_error``.
    """
    if isinstance(exc, FileListMissingError):
        return FILE_LIST_REQUIRED_TITLE
    return FILE_LIST_ERROR_TITLE


def file_list_error_message(exc: BaseException, artifact: str) -> str:
    """
    Message for a run that ends because the file list cannot be used: the
    request to run File List for a missing file list, the database error for
    a failed query.

    For extractors that write their manifest in their own way and cannot use
    ``abort_on_file_list_error``.
    """
    if isinstance(exc, FileListMissingError):
        return str(exc)
    return f"File list discovery for {artifact} failed (database error): {exc}"


class PartitionUnavailable(Exception):
    """
    The files that the file list gives for a partition cannot be read.

    Raised by ``open_listed_partition`` before any file is read. ``reason``
    is the text for ``record_skipped_partition``.
    """

    def __init__(self, partition_index: Optional[int], reason: str) -> None:
        super().__init__(f"partition {partition_index}: {reason}")
        self.partition_index = partition_index
        self.reason = reason


@contextmanager
def open_listed_partition(evidence_fs, partition_index: Optional[int]) -> Iterator:
    """
    Yield the filesystem to read the files that the file list gives for
    ``partition_index``.

    - Files of the open filesystem (``is_on_open_filesystem``) are read from
      ``evidence_fs`` itself.
    - Files of another partition of an EWF image are read from that
      partition, opened from the EWF paths and closed on exit.

    Never yields the open filesystem for another partition's files: a file
    with the same path there would be copied and recorded for a partition it
    was not read from.

    Raises:
        PartitionUnavailable: before anything is yielded, if the partition
            cannot be read: the evidence has no EWF paths
            (``NO_EWF_PATHS_REASON``), opening the partition failed, or
            opening it gave another partition than the one requested.
            Callers skip its files with ``record_skipped_partition``.
            Exceptions raised inside the ``with`` block are not converted.

    Example:
        try:
            with open_listed_partition(evidence_fs, partition_index) as fs:
                for match in matches:
                    data = read_listed_file(fs, match.file_path, match).content
        except PartitionUnavailable as exc:
            record_skipped_partition(
                manifest_data, callbacks, partition_index,
                [m.file_path for m in matches], exc.reason,
            )
    """
    if is_on_open_filesystem(evidence_fs, partition_index):
        yield evidence_fs
        return

    reason = unreadable_partition_reason(evidence_fs, partition_index)
    if reason:
        raise PartitionUnavailable(partition_index, reason)

    fs = open_partition_handle(get_ewf_paths_from_evidence_fs(evidence_fs), partition_index)
    LOGGER.debug("Opened partition %s for extraction", partition_index)
    try:
        yield fs
    finally:
        close_partition_handle(fs, partition_index)


def open_partition_handle(ewf_paths, partition_index: Optional[int]):
    """
    Open a partition of an EWF image as a new filesystem handle, and check
    that it is the partition that was asked for.

    For code that needs a handle of its own, such as a worker thread. Other
    callers use ``open_listed_partition``, which also reads the open
    partition's files from the open filesystem. The caller closes the handle.

    Raises:
        PartitionUnavailable: opening the partition failed, or it gave another
            partition (``PyEwfTskFS`` falls back to a filesystem at offset 0
            and then reports partition 0). No handle is left open.
    """
    from core.evidence_fs import open_ewf_partition

    try:
        # One open at a time: it parses the partition table with pyewf /
        # pytsk3, which are not safe to use from several threads
        with _OPEN_HANDLE_LOCK:
            fs = open_ewf_partition(ewf_paths, partition_index=partition_index)
    except Exception as exc:
        raise PartitionUnavailable(
            partition_index,
            f"the partition could not be opened ({type(exc).__name__}: {exc})",
        ) from exc

    # PyEwfTskFS falls back to a filesystem at offset 0 when it finds one;
    # that is not the partition the file list gives for the files.
    opened_index = getattr(fs, "partition_index", partition_index)
    if (
        isinstance(partition_index, int) and partition_index >= 1
        and isinstance(opened_index, int) and not isinstance(opened_index, bool)
        and opened_index != partition_index
    ):
        close_partition_handle(fs, partition_index)
        raise PartitionUnavailable(
            partition_index,
            f"opening the partition gave partition {opened_index} instead",
        )
    return fs


def close_partition_handle(fs, partition_index: Optional[int]) -> None:
    """Close a partition handle that was opened for extraction (for example by
    ``open_partition_handle``); errors are only logged."""
    close_method = getattr(fs, "close", None)
    if callable(close_method):
        try:
            close_method()
        except Exception as exc:
            LOGGER.debug("Error closing partition %s handle: %s", partition_index, exc)


@contextmanager
def open_partition_for_extraction(
    evidence_fs_or_paths,
    partition_index: Optional[int],
) -> Iterator:
    """
    Context manager to open a specific partition for extraction.

    Handles proper resource cleanup and logging. Use this when you need
    to extract files from a partition different from the main evidence_fs.

    New callers should use ``open_listed_partition``: it reads the open
    partition's files from the open filesystem, applies the rule for evidence
    without EWF paths (#79) and reports a partition that cannot be opened.

    Without a partition index the first argument must be the filesystem
    itself. A list of EWF paths is rejected (#91): it would be yielded as the
    "filesystem", and nothing would be read from it. With a partition index
    the first argument must be a list or tuple of EWF paths; a filesystem is
    rejected (#101).

    Args:
        evidence_fs_or_paths: Either an existing evidence_fs object to use directly
                              (when partition_index is None), or a list of EWF paths
                              to open a specific partition.
        partition_index: Partition index to open (1-based for partitioned disks).
                         If None, uses the provided evidence_fs directly.

    Yields:
        Filesystem instance for the specified partition, or the original evidence_fs

    Raises:
        RuntimeError: If partition cannot be opened
        TypeError: If ``partition_index`` is None and the first argument is a
            list of paths, not a filesystem; or if ``partition_index`` is given
            and the first argument is not a list or tuple of EWF paths

    Example:
        # For multi-partition support:
        ewf_paths = get_ewf_paths_from_evidence_fs(evidence_fs)
        for partition_idx in result.partitions_with_matches:
            with open_partition_for_extraction(ewf_paths, partition_idx) as fs:
                for match in result.matches_by_partition[partition_idx]:
                    data = read_listed_file(fs, match.file_path, match).content

        # Evidence without EWF paths (directory evidence), partition_index=None:
        with open_partition_for_extraction(evidence_fs, None) as fs:
            # fs is the original evidence_fs
    """
    # If partition_index is None, use the provided evidence_fs directly
    if partition_index is None:
        if isinstance(evidence_fs_or_paths, (list, tuple, str, Path)):
            raise TypeError(
                "open_partition_for_extraction needs the evidence filesystem when "
                "partition_index is None, not EWF paths"
            )
        yield evidence_fs_or_paths
        return

    # Otherwise, open the specified partition from EWF paths. A filesystem
    # object here used to fail with "'MountedFS' object is not subscriptable"
    # (#101); evidence without EWF paths has no other partition to open.
    if not isinstance(evidence_fs_or_paths, (list, tuple)):
        raise TypeError(
            "open_partition_for_extraction needs the EWF paths when a partition "
            f"index is given, not {type(evidence_fs_or_paths).__name__}"
        )

    from core.evidence_fs import open_ewf_partition

    ewf_paths = evidence_fs_or_paths
    LOGGER.debug("Opening partition %d from %s", partition_index, ewf_paths[0] if ewf_paths else "unknown")

    fs = None
    try:
        fs = open_ewf_partition(ewf_paths, partition_index=partition_index)
        yield fs
    finally:
        if fs is not None:
            close_partition_handle(fs, partition_index)


def check_file_list_available(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
) -> tuple[bool, int]:
    """
    Check if file_list table is populated for this evidence.

    Args:
        evidence_conn: Evidence database connection
        evidence_id: Evidence ID

    Returns:
        Tuple of (is_available, file_count). ``(False, 0)`` means that the
        file list has no rows for this evidence.

    Raises:
        FileListQueryError: If the query fails (locked database, missing
            ``file_list`` table). That is not "no file list": whether there
            is one is unknown.
    """
    try:
        cursor = evidence_conn.execute(
            "SELECT COUNT(*) FROM file_list WHERE evidence_id = ?",
            (evidence_id,),
        )
        count = cursor.fetchone()[0]
    except sqlite3.Error as e:
        LOGGER.error("file_list availability check failed: %s", e)
        raise FileListQueryError(str(e)) from e
    return count > 0, count


def require_file_list(evidence_conn, evidence_id: int) -> int:
    """
    Return the number of file list rows of the evidence, or raise if it has
    no file list.

    Every extractor that finds its files through the file list calls this
    before discovery. The file list is the only source: without one the run
    ends with an error (``abort_on_file_list_error``), and no filesystem is
    searched in its place (#91). A search of the open filesystem would cover
    one partition only, and the run would look complete.

    Args:
        evidence_conn: Evidence database connection, or None
        evidence_id: Evidence ID

    Returns:
        Number of file list rows for the evidence (at least 1)

    Raises:
        FileListMissingError: If ``evidence_conn`` is None or the file list
            has no rows for the evidence.
        FileListQueryError: If the query fails (see
            ``check_file_list_available``).

    Example:
        try:
            count = require_file_list(evidence_conn, evidence_id)
            result = discover_from_file_list(evidence_conn, evidence_id, ...)
        except Exception as exc:
            return abort_on_discovery_error(
                exc, "history databases", manifest_data, output_dir, callbacks,
                extractor_name=self.metadata.name, evidence_id=evidence_id,
                collector=collector,
            )
    """
    if evidence_conn is None:
        raise FileListMissingError()
    available, count = check_file_list_available(evidence_conn, evidence_id)
    if not available:
        raise FileListMissingError()
    return count


def get_partition_stats(
    evidence_conn: sqlite3.Connection,
    evidence_id: int,
) -> Dict[int, int]:
    """
    Get file count statistics per partition.

    Args:
        evidence_conn: Evidence database connection
        evidence_id: Evidence ID

    Returns:
        Dict mapping partition_index -> file_count
    """
    stats = {}
    try:
        cursor = evidence_conn.execute(
            """
            SELECT partition_index, COUNT(*) as file_count
            FROM file_list
            WHERE evidence_id = ?
            GROUP BY partition_index
            ORDER BY partition_index
            """,
            (evidence_id,),
        )
        for row in cursor:
            partition_idx = row[0] if row[0] is not None else 0
            stats[partition_idx] = row[1]
    except sqlite3.Error as e:
        LOGGER.error("Failed to get partition stats: %s", e)

    return stats
