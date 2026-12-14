"""
The name a picture is shown under, and its sources in a fixed order (issue #158).

``images`` has one row per picture (evidence and SHA-256). Its ``filename``
and ``rel_path`` are the name and the path of the copy in the case folder,
written by the extractor that ingested the picture first. Every find of the
picture is a row of ``image_discoveries``. The copy's name therefore depends
on the order of the ingestions: a carver names a picture by its offset, a
browser cache by a part of its hash.

The name shown is worked out from the finds, never stored, by a fixed order:

1. the name on the file system: the last part of the path of a Filesystem
   Images find. Of several paths, the first by partition (not recorded
   last) and path.
2. the file name of a cache URL: the last part of the path of the URL of a
   browser cache entry (``CACHE_URL_SOURCES``), without query and fragment,
   as it is written in the URL (percent-encoding is not decoded). A URL
   without a scheme followed by ``://`` (``data:``, ``blob:``), without a
   path, or whose path ends with ``/`` gives no name. Of several URLs, the
   first by its text that gives a name.
3. the name the carver gave: the last part of the output path of a carver
   find. Of several finds, the first by extractor, offset and output path.
4. the name of the copy (``images.filename``).

Other finds give no name: where they have an ``fs_path``, it is the database
or folder the picture was stored in, and their ``cache_url`` is a page, an
origin or the URL of an icon. They are favicons, top site thumbnails, album
art of Media History, IndexedDB values and Chromium blockfile data that no
cache entry names.

The name is an SQL expression, so that a page of the Images tab is read and
sorted by one query and every case shows it without a new extraction. The
stored values are only read.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

__all__ = [
    "FILE_SYSTEM_SOURCE",
    "CACHE_URL_SOURCES",
    "NAME_FROM_FILE_SYSTEM",
    "NAME_FROM_CACHE_URL",
    "NAME_FROM_CARVER",
    "NAME_OF_COPY",
    "SOURCE_FILE_SYSTEM",
    "SOURCE_CACHE_URL",
    "SOURCE_CARVER",
    "SOURCE_OTHER",
    "ImageNameSql",
    "ImageSource",
    "image_name_sql",
    "image_name_sql_for",
    "get_image_display_name",
    "fetch_image_sources",
]

# discovered_by of the finds on the file system
FILE_SYSTEM_SOURCE = "filesystem_images"

# discovered_by of the browser caches: their cache_url is the URL the
# picture was loaded from
CACHE_URL_SOURCES: Tuple[str, ...] = (
    "cache_appcache",
    "cache_blockfile",
    "cache_firefox",
    "cache_simple",
    "safari_cache",
)

# Where the name shown comes from (get_image_display_name)
NAME_FROM_FILE_SYSTEM = "file_system"
NAME_FROM_CACHE_URL = "cache_url"
NAME_FROM_CARVER = "carver"
NAME_OF_COPY = "copy"

# Kinds of sources (fetch_image_sources), in the order of the name rule
SOURCE_FILE_SYSTEM = "file_system"
SOURCE_CACHE_URL = "cache_url"
SOURCE_CARVER = "carver"
SOURCE_OTHER = "other"

# Most SQLite builds allow 999 or more host parameters per statement
_ID_CHUNK_SIZE = 500


def _last_part(expr: str) -> str:
    """SQL: the text after the last ``/`` of ``expr``.

    All of it without a ``/``; empty when it ends with ``/``. ``rtrim``
    removes from the right every character that is not ``/``.
    """
    return f"substr({expr}, length(rtrim({expr}, replace({expr}, '/', ''))) + 1)"


def _finds(alias: str) -> str:
    """SQL: the finds of the picture of the ``images`` row ``alias``."""
    return (
        "FROM image_discoveries d "
        f"WHERE d.evidence_id = {alias}.evidence_id AND d.image_id = {alias}.id"
    )


# A Filesystem Images find whose path names a file
_FILE_SYSTEM_FIND = (
    f"d.discovered_by = '{FILE_SYSTEM_SOURCE}' "
    "AND d.fs_path IS NOT NULL AND d.fs_path != '' AND substr(d.fs_path, -1) != '/'"
)


def _path_order(has_partition: bool) -> str:
    """SQL: paths by partition (not recorded last), then by path."""
    if has_partition:
        return "d.partition_index IS NULL, d.partition_index, d.fs_path"
    return "d.fs_path"


def _file_system_name(alias: str, has_partition: bool) -> str:
    return (
        f"(SELECT {_last_part('d.fs_path')} {_finds(alias)} AND {_FILE_SYSTEM_FIND} "
        f"ORDER BY {_path_order(has_partition)} LIMIT 1)"
    )


# Ends every step of the URL name. A subquery with LIMIT is not merged into
# a query with LIMIT, so each step reads the column of the step before it
# once: merged, every step would repeat the whole text of the steps before
# it (thousands of operations per find).
_STEP = " LIMIT -1"


def _cache_url_name(alias: str) -> str:
    sources = ", ".join(f"'{source}'" for source in CACHE_URL_SOURCES)
    # Steps, one per level: cut the fragment, cut the query, take the path
    # after scheme and authority, take its last part.
    without_fragment = (
        f"SELECT d.cache_url AS url, CASE WHEN instr(d.cache_url, '#') > 0 "
        "THEN substr(d.cache_url, 1, instr(d.cache_url, '#') - 1) ELSE d.cache_url END AS f "
        f"{_finds(alias)} AND d.discovered_by IN ({sources}) AND d.cache_url IS NOT NULL{_STEP}"
    )
    without_query = (
        "SELECT url, CASE WHEN instr(f, '?') > 0 THEN substr(f, 1, instr(f, '?') - 1) ELSE f END AS b "
        f"FROM ({without_fragment}){_STEP}"
    )
    scheme = "substr(b, 1, instr(b, '://') - 1)"
    rest = "substr(b, instr(b, '://') + 3)"
    path = (
        "SELECT url, CASE WHEN instr(b, '://') > 1 "
        f"AND {scheme} GLOB '[A-Za-z]*' AND NOT {scheme} GLOB '*[^A-Za-z0-9+.-]*' "
        f"AND instr({rest}, '/') > 0 "
        f"THEN substr({rest}, instr({rest}, '/')) END AS p "
        f"FROM ({without_query}){_STEP}"
    )
    names = f"SELECT url, {_last_part('p')} AS name FROM ({path}) WHERE p IS NOT NULL{_STEP}"
    return f"(SELECT name FROM ({names}) WHERE name != '' ORDER BY url LIMIT 1)"


def _carver_name(alias: str) -> str:
    outputs = (
        "SELECT d.discovered_by AS tool, d.carved_offset_bytes AS offset_bytes, "
        "replace(d.carved_tool_output, char(92), '/') AS t "
        f"{_finds(alias)} AND d.carved_tool_output IS NOT NULL"
    )
    return (
        f"(SELECT {_last_part('t')} FROM ({outputs}) "
        "WHERE t != '' AND substr(t, -1) != '/' "
        "ORDER BY tool, offset_bytes IS NULL, offset_bytes, t LIMIT 1)"
    )


def _path_count(alias: str, has_partition: bool) -> str:
    if not has_partition:
        return f"(SELECT COUNT(DISTINCT d.fs_path) {_finds(alias)} AND {_FILE_SYSTEM_FIND})"
    # A row without partition next to one with a partition for the same
    # path comes from a run ingested before #122: the same file
    return (
        "(SELECT COUNT(*) FROM (SELECT DISTINCT d.partition_index, d.fs_path "
        f"{_finds(alias)} AND {_FILE_SYSTEM_FIND} "
        "AND (d.partition_index IS NOT NULL OR NOT EXISTS ("
        "SELECT 1 FROM image_discoveries e WHERE e.evidence_id = d.evidence_id "
        "AND e.image_id = d.image_id AND e.discovered_by = d.discovered_by "
        "AND e.fs_path = d.fs_path AND e.partition_index IS NOT NULL))))"
    )


@dataclass(frozen=True)
class ImageNameSql:
    """SQL expressions for a row of ``images`` under an alias.

    Attributes:
        name: the name shown
        kind: where it comes from (``NAME_FROM_*`` or ``NAME_OF_COPY``)
        first_path: the first path on the file system (by partition and
            path), NULL without a Filesystem Images find
        path_count: the number of places on the file system (path and
            partition)
    """

    name: str
    kind: str
    first_path: str
    path_count: str


def image_name_sql(alias: str = "i", *, has_partition: bool = True) -> ImageNameSql:
    """The expressions for a database that has ``image_discoveries``.

    ``has_partition``: the table has ``partition_index``. A database opened
    by the application always has it.
    """
    file_system = _file_system_name(alias, has_partition)
    cache_url = _cache_url_name(alias)
    carver = _carver_name(alias)
    return ImageNameSql(
        name=f"COALESCE({file_system}, {cache_url}, {carver}, {alias}.filename)",
        kind=(
            f"CASE WHEN {file_system} IS NOT NULL THEN '{NAME_FROM_FILE_SYSTEM}' "
            f"WHEN {cache_url} IS NOT NULL THEN '{NAME_FROM_CACHE_URL}' "
            f"WHEN {carver} IS NOT NULL THEN '{NAME_FROM_CARVER}' "
            f"ELSE '{NAME_OF_COPY}' END"
        ),
        first_path=(
            f"(SELECT d.fs_path {_finds(alias)} AND {_FILE_SYSTEM_FIND} "
            f"ORDER BY {_path_order(has_partition)} LIMIT 1)"
        ),
        path_count=_path_count(alias, has_partition),
    )


def _columns(conn: sqlite3.Connection, table: str) -> set:
    try:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    except sqlite3.Error:
        return set()


def image_name_sql_for(conn: sqlite3.Connection, alias: str = "i") -> ImageNameSql:
    """The expressions for the database of ``conn``.

    A database that was not opened by the application may have no
    ``image_discoveries`` or no ``partition_index``: the name shown is then
    the name of the copy, or the paths are ordered by path only.
    """
    columns = _columns(conn, "image_discoveries")
    if not columns:
        return ImageNameSql(
            name=f"{alias}.filename",
            kind=f"'{NAME_OF_COPY}'",
            first_path="NULL",
            path_count="0",
        )
    return image_name_sql(alias, has_partition="partition_index" in columns)


def get_image_display_name(
    conn: sqlite3.Connection, evidence_id: int, image_id: int
) -> Optional[Tuple[str, str]]:
    """``(name shown, where it comes from)`` of one picture; None if there is no such row."""
    names = image_name_sql_for(conn, "i")
    row = conn.execute(
        f"SELECT {names.name}, {names.kind} FROM images i WHERE i.evidence_id = ? AND i.id = ?",
        (evidence_id, image_id),
    ).fetchone()
    if row is None:
        return None
    return row[0], row[1]


@dataclass(frozen=True)
class ImageSource:
    """One source of a picture with its fact.

    Attributes:
        kind: ``SOURCE_FILE_SYSTEM``, ``SOURCE_CACHE_URL``, ``SOURCE_CARVER``
            or ``SOURCE_OTHER``
        discovered_by: the extractor, as stored
        path: the path on the evidence (``fs_path``): the file for the file
            system, the database or folder for another source
        partition: the partition of the path; None if not recorded
        url: the stored URL (``cache_url``)
        offset: the offset of a carver in bytes
        output: the output path of a carver
    """

    kind: str
    discovered_by: str
    path: Optional[str] = None
    partition: Optional[int] = None
    url: Optional[str] = None
    offset: Optional[int] = None
    output: Optional[str] = None


_KIND_ORDER = {
    SOURCE_FILE_SYSTEM: 0,
    SOURCE_CACHE_URL: 1,
    SOURCE_CARVER: 2,
    SOURCE_OTHER: 3,
}


def _none_last(value: Any) -> Tuple[int, Any]:
    return (1, 0) if value is None else (0, value)


def _sort_key(source: ImageSource) -> tuple:
    kind = _KIND_ORDER[source.kind]
    if source.kind == SOURCE_FILE_SYSTEM:
        return (kind, _none_last(source.partition), source.path or "")
    if source.kind == SOURCE_CACHE_URL:
        return (kind, source.discovered_by, source.url or "")
    if source.kind == SOURCE_CARVER:
        return (kind, source.discovered_by, _none_last(source.offset), source.output or "")
    return (kind, source.discovered_by, source.url or "", source.path or "", _none_last(source.partition))


def _source_of(row: Sequence[Any]) -> ImageSource:
    discovered_by, path, partition, url, offset, output = row
    discovered_by = discovered_by or ""
    if discovered_by == FILE_SYSTEM_SOURCE and path:
        return ImageSource(SOURCE_FILE_SYSTEM, discovered_by, path=path, partition=partition)
    if discovered_by in CACHE_URL_SOURCES:
        return ImageSource(SOURCE_CACHE_URL, discovered_by, url=url or None)
    if output is not None or offset is not None:
        return ImageSource(SOURCE_CARVER, discovered_by, offset=offset, output=output)
    return ImageSource(
        SOURCE_OTHER, discovered_by, path=path or None, partition=partition, url=url or None
    )


def _without_unrecorded_duplicates(sources: Iterable[ImageSource]) -> List[ImageSource]:
    """Drop a file system source without partition whose path has one with a partition.

    Such a row comes from a run ingested before #122 and names the same file.
    """
    sources = list(sources)
    recorded = {
        source.path for source in sources
        if source.kind == SOURCE_FILE_SYSTEM and source.partition is not None
    }
    return [
        source for source in sources
        if not (
            source.kind == SOURCE_FILE_SYSTEM
            and source.partition is None
            and source.path in recorded
        )
    ]


def fetch_image_sources(
    conn: sqlite3.Connection, evidence_id: int, image_ids: Sequence[int]
) -> Dict[int, List[ImageSource]]:
    """Every source of each picture with its fact, in a fixed order.

    The order follows the name rule: the file system (by partition, not
    recorded last, and path), the browser caches (by extractor and URL), the
    carvers (by extractor, offset and output path), then the other sources
    (by extractor, URL and path). Equal sources (the same find in two runs)
    are listed once. Pictures without a find are left out.
    """
    if not image_ids:
        return {}
    columns = _columns(conn, "image_discoveries")
    if not columns:
        return {}
    partition = "partition_index" if "partition_index" in columns else "NULL"
    found: Dict[int, set] = {}
    ids = list(image_ids)
    for start in range(0, len(ids), _ID_CHUNK_SIZE):
        chunk = ids[start:start + _ID_CHUNK_SIZE]
        placeholders = ",".join("?" * len(chunk))
        rows = conn.execute(
            f"""
            SELECT image_id, discovered_by, fs_path, {partition}, cache_url,
                   carved_offset_bytes, carved_tool_output
            FROM image_discoveries
            WHERE evidence_id = ? AND image_id IN ({placeholders})
            """,
            (evidence_id, *chunk),
        )
        for row in rows:
            found.setdefault(row[0], set()).add(_source_of(tuple(row[1:])))
    return {
        image_id: sorted(_without_unrecorded_duplicates(sources), key=_sort_key)
        for image_id, sources in found.items()
    }
