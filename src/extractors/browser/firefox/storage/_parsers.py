"""
Firefox Browser Storage Parser Modules.

This module contains the parser functions for each storage type extracted from
Firefox browsers: webappsstore.sqlite, data.sqlite (Local Storage) and the
SQLite files of IndexedDB.

A row that cannot be used is left out and counted, a value that cannot be read
leaves its row, and a table that belongs to every such file and cannot be read
is reported: all in the ``UnreadParts`` of the file (#233).

All parsers accept an optional ExtractionWarningCollector to report unknown
tables, columns and enum values.
"""

from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path, PurePosixPath
from typing import Any, Dict, Iterator, List, NamedTuple, Optional, Set, Tuple, TYPE_CHECKING

from extractors._shared.extraction_warnings import track_unknown_values, warn_unknown_schema
from extractors._shared.unread_parts import (
    PartNotRead,
    TextLimit,
    UnreadParts,
    column_list,
    has_table,
    id_key,
    open_copy,
    read_all,
    read_rows,
    require_tables,
    table_columns,
    text_encoding,
    value_not_read,
)
from .._parsers import _parse_origin_attributes
from ._schemas import (
    KNOWN_WEBAPPSSTORE_TABLES,
    KNOWN_WEBAPPSSTORE_COLUMNS,
    WEBAPPSSTORE_TABLE_PATTERNS,
    KNOWN_MODERN_LS_TABLES,
    KNOWN_MODERN_LS_DATA_COLUMNS,
    MODERN_LS_TABLE_PATTERNS,
    KNOWN_INDEXEDDB_TABLES,
    KNOWN_INDEXEDDB_OBJECT_DATA_COLUMNS,
    KNOWN_INDEXEDDB_INDEX_DATA_COLUMNS,
    INDEXEDDB_INDEX_TABLES,
    INDEXEDDB_TABLE_PATTERNS,
    COMPRESSION_SNAPPY,
    COMPRESSION_TYPES,
    CONVERSION_TYPES,
    CONVERSION_UTF8,
)
from ._snappy import decompress
from .analyzer import MAX_JSON_LENGTH

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

from core.database.helpers.firefox_profiles import user_context_id_or_none
from core.database.helpers.sql_utils import bindable_record

# Different compression and conversion types of a file that are looked at for
# an extraction warning
_MAX_TYPES = 50
# The origin folder of modern Local Storage and of IndexedDB
_ORIGIN_FOLDER = re.compile(r"storage/default/([^/]+)/(?:ls|idb)/")


# =============================================================================
# Helper Functions
# =============================================================================

def classify_value_type(value: str) -> str:
    """Classify the type of a storage value."""
    if not value:
        return "empty"

    value = value.strip()

    # (The objects of a longer JSON text would take many times its size)
    if value.startswith(("{", "[")) and len(value) <= MAX_JSON_LENGTH:
        try:
            json.loads(value)
            return "json"
        except Exception:
            pass

    if len(value) <= 5 and value.lower() in ("true", "false"):
        return "boolean"

    try:
        float(value)
        return "number"
    except ValueError:
        pass

    return "string"


def decode_firefox_scope(scope: str) -> str:
    """
    Decode Firefox webappsstore scope to origin.

    Scope format: moc.elpmaxe.:https:443
    Firefox stores domain parts individually reversed, then in reverse order
    moc = com reversed, elpmaxe = example reversed
    So "moc.elpmaxe." decodes to "example.com"
    """
    if not scope:
        return ""

    parts = scope.split(":")
    if len(parts) >= 2:
        reversed_host = parts[0]
        scheme = parts[1] if len(parts) > 1 else "https"
        port = parts[2] if len(parts) > 2 else ""

        # Decode: each part is individually reversed, then order is reversed
        host_parts = [p[::-1] for p in reversed_host.split(".") if p]
        host = ".".join(reversed(host_parts))

        origin = f"{scheme}://{host}"
        if port and port not in ("80", "443", ""):
            origin += f":{port}"
        return origin

    return scope


def container_of_attributes(attributes: Any) -> int:
    """
    The number of the Firefox container in an origin attributes suffix
    (``^userContextId=2&firstPartyDomain=…``, #4); 0 without one: the data
    belongs to no container.
    """
    if not isinstance(attributes, str) or not attributes:
        return 0
    return user_context_id_or_none(_parse_origin_attributes(attributes)["user_context_id"]) or 0


def container_of_storage_path(path: str) -> Optional[int]:
    """
    The number of the Firefox container of a file below ``storage/default``,
    from the name of the origin folder (``https+++example.org^userContextId=2``);
    0 for a folder without a container, None for a path without such a folder.
    """
    match = _ORIGIN_FOLDER.search(path)
    if match is None:
        return None
    _, caret, attributes = match.group(1).partition("^")
    return container_of_attributes(caret + attributes)


# =============================================================================
# Local Storage
# =============================================================================

def _decoded(data: bytes, encoding: str, part: str, unread: Optional[UnreadParts]) -> str:
    """
    The text of the bytes of a value. A damaged one is counted and keeps what
    can be read, with U+FFFD for the rest. Half a surrogate pair is no damage
    in UTF-16: a text of a web page may hold one.
    """
    errors = "strict" if encoding == "UTF-8" else "surrogatepass"
    try:
        return data.decode(encoding, errors)
    except UnicodeDecodeError:
        value_not_read(ValueError(f"the text of a value is not valid {encoding}"), part, unread)
        # (Only an odd number of bytes fails in UTF-16)
        return data.decode(encoding, "replace") if errors == "strict" else data[:-1].decode(encoding, errors)


def _local_storage_record(loc: Dict, run_id: str, source_file: str) -> Dict[str, Any]:
    """The values every row of a file has."""
    return {
        "run_id": run_id,
        "browser": loc.get("browser", "firefox"),
        "profile": loc.get("profile"),
        "source_path": source_file,
        "partition_index": loc.get("partition_index"),
    }


def parse_webappsstore(
    sqlite_path: Path,
    loc: Dict,
    run_id: str,
    excerpt_size: int,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> Iterator[Tuple[Dict[str, Any], str]]:
    """
    Parse Firefox webappsstore.sqlite (legacy Local Storage).

    Args:
        sqlite_path: Path to extracted SQLite file
        loc: Location metadata dict
        run_id: Extraction run ID
        excerpt_size: Characters of a value that are kept in its record
        warning_collector: Optional warning collector
        unread: Takes the rows and values that could not be read (#233).
            Without it they raise ``PartNotRead``.
        callbacks: Of the run; its log says when the copy was read with an
            open transaction rolled back

    Yields:
        The record of a key, and its whole value (for the search)

    Raises:
        PartNotRead: The file could not be opened, has no table
            webappsstore2, or reading it stopped
    """
    source_file = loc.get("logical_path", str(sqlite_path))
    common = _local_storage_record(loc, run_id, source_file)
    part = "Local Storage"

    with open_copy(sqlite_path, callbacks) as conn:
        warn_unknown_schema(
            warning_collector, conn, source_file, "local_storage",
            known_tables=KNOWN_WEBAPPSSTORE_TABLES, patterns=WEBAPPSSTORE_TABLE_PATTERNS,
            known_columns={"webappsstore2": KNOWN_WEBAPPSSTORE_COLUMNS},
        )
        require_tables(conn, "webappsstore2")
        encoding = text_encoding(conn)
        # The container of the origin (#4); old versions have no such column
        columns = table_columns(conn, "webappsstore2")
        has_attributes = "originattributes" in columns

        def record(row: Dict[str, Any]) -> Tuple[Dict[str, Any], str]:
            stored = row["value"] or b""
            value = _decoded(stored, encoding, part, unread)
            container = None
            if has_attributes and (row["no_attributes"] or row["attributes"] is not None):
                container = container_of_attributes(row["attributes"])
            return bindable_record({
                **common,
                "origin": decode_firefox_scope(row["scope"] or ""),
                "key": row["key"] or "",
                "value": value[:excerpt_size],
                "value_type": classify_value_type(value),
                # In UTF-8; of a damaged value the size it has in the file
                "value_size": len(stored if encoding == "UTF-8" else value.encode("utf-8", "surrogatepass")),
                "user_context_id": container,
                "notes": None,
            }), value

        attributes = "originAttributes" if has_attributes else "NULL"
        yield from read_rows(
            conn,
            f"SELECT scope, key, CAST(value AS BLOB) AS value, {attributes} AS attributes,"
            f" {attributes} IS NULL AS no_attributes FROM webappsstore2",
            "webappsstore2",
            record,
            texts=("scope", "key"), side_texts=("attributes",),
            limit=TextLimit.of(conn), unread=unread, part=part,
        )


def parse_modern_localstorage(
    sqlite_path: Path,
    loc: Dict,
    run_id: str,
    excerpt_size: int,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> Iterator[Tuple[Dict[str, Any], str]]:
    """
    Parse modern Firefox LocalStorage (data.sqlite).

    Since version 68 Firefox stores Local Storage per origin at
    storage/default/{origin}/ls/data.sqlite, one row per key. A value is
    stored as UTF-8, or as UTF-16 when it holds half a surrogate pair, and
    compressed when that makes it shorter (dom/localstorage/LSValue.cpp).
    Up to version 4 of the database (Firefox 68 to about 95) the columns have
    other names, every value is UTF-8, and a compressed one has the type TEXT;
    the upgrade to version 5 keeps that type.

    Args, Yields, Raises: As ``parse_webappsstore``, for the table data. A
        value that cannot be decompressed is None in its record, with a note.
    """
    source_file = loc.get("logical_path", str(sqlite_path))
    part = "Local Storage"
    found_compression_types: Set[Any] = set()
    found_conversion_types: Set[Any] = set()

    with open_copy(sqlite_path, callbacks) as conn:
        warn_unknown_schema(
            warning_collector, conn, source_file, "local_storage",
            known_tables=KNOWN_MODERN_LS_TABLES, patterns=MODERN_LS_TABLE_PATTERNS,
            known_columns={"data": KNOWN_MODERN_LS_DATA_COLUMNS},
        )
        require_tables(conn, "data")
        common = {
            **_local_storage_record(loc, run_id, source_file),
            "origin": loc.get("origin") or _origin_of_data_file(conn, unread),
            "user_context_id": container_of_storage_path(source_file),
        }
        encoding = text_encoding(conn)
        limit = TextLimit.of(conn)
        # Apart: values beyond the limit must not cost the rows after them
        origins = TextLimit.of(conn)
        columns = table_columns(conn, "data")

        def record(row: Dict[str, Any]) -> Tuple[Dict[str, Any], str]:
            # The origin of the file is in every one of its rows
            origins.take_size(len(common["origin"]))
            stored = row["value"] or b""
            compression = conversion = 0
            value: Optional[str] = None
            try:
                compression = _type_of_value(row, "compression_type")
                conversion = _type_of_value(row, "conversion_type")
                for found, number in (found_compression_types, compression), (found_conversion_types, conversion):
                    if len(found) < _MAX_TYPES:
                        found.add(number)
                if compression not in COMPRESSION_TYPES:
                    raise ValueError(f"the compression type {compression} of a value is not known")
                if conversion not in CONVERSION_TYPES:
                    raise ValueError(f"the conversion type {conversion} of a value is not known")
                data = decompress(stored, limit) if compression == COMPRESSION_SNAPPY else stored
            except ValueError as error:
                value_not_read(error, part, unread)
                notes = [f"compression={compression}"] if compression else []
                how = ", Snappy" if compression == COMPRESSION_SNAPPY else ""
                notes.append(f"value not read ({len(stored)} bytes stored{how})")
            else:
                notes = [f"compression={compression}"] if compression else []
                # A text that is not compressed is in the encoding of the database
                as_text = row["value_kind"] != "blob" and compression != COMPRESSION_SNAPPY
                value = _decoded(
                    data, encoding if as_text else "UTF-8" if conversion == CONVERSION_UTF8 else "UTF-16le",
                    part, unread,
                )
            length = row["utf16_length"]
            if length is None and value is not None:
                length = len(value.encode("utf-16-le", "surrogatepass")) // 2
            return bindable_record({
                **common,
                "key": row["key"] or "",
                "value": None if value is None else value[:excerpt_size],
                "value_type": None if value is None else classify_value_type(value),
                # In UTF-16, as a web page has it
                "value_size": None if length is None else length * 2,
                "notes": "; ".join(notes) or None,
            }), value or ""

        names = column_list(
            columns, ("utf16_length", "compression_type"),
            older={"utf16_length": ("utf16Length",), "compression_type": ("compressed",)},
        )
        conversion_type = "conversion_type" if "conversion_type" in columns else f"{CONVERSION_UTF8} AS conversion_type"
        try:
            yield from read_rows(
                conn,
                f"SELECT key, CAST(value AS BLOB) AS value, typeof(value) AS value_kind, {names}, {conversion_type}"
                " FROM data",
                "data",
                record,
                texts=("key",), side_numbers=("utf16_length",),
                limit=limit, unread=unread, part=part,
            )
        finally:
            for known, found, name in (
                (COMPRESSION_TYPES, found_compression_types, "COMPRESSION_TYPE"),
                (CONVERSION_TYPES, found_conversion_types, "CONVERSION_TYPE"),
            ):
                track_unknown_values(
                    known, found, warning_collector=warning_collector, value_name=name,
                    source_file=source_file, artifact_type="local_storage",
                )


def _type_of_value(row: Dict[str, Any], column: str) -> int:
    value = row[column]
    if value is not None and not isinstance(value, int):
        raise ValueError(f"{column} is {type(value).__name__}, not a number")
    return value or 0


def _origin_of_data_file(conn: sqlite3.Connection, unread: Optional[UnreadParts]) -> str:
    """The origin a data.sqlite gives itself, for one whose folder gives none."""
    def rows() -> Iterator[str]:
        require_tables(conn, "database")
        yield from read_rows(
            conn, "SELECT origin FROM database LIMIT 1", "database",
            lambda row: row["origin"] or "", texts=("origin",), unread=unread, part="origin",
        )

    return next(iter(read_all(rows(), "origin", unread)), "")


# =============================================================================
# IndexedDB Parser
# =============================================================================

_DATABASE_DETAILS = "details of the database"
_STORE_NAMES = "names of the object stores"
_OBJECT_DATA = "object data"


class IndexedDBFile(NamedTuple):
    """What a file of IndexedDB holds beside the rows of its indexes."""

    # The columns of indexeddb_databases. ``origin`` is the origin of the
    # file's folder, else the origin in its ``database`` table
    record: Dict[str, Any]
    # For indexeddb_entries
    entries: List[Dict[str, Any]]
    # Id -> name of the object stores, as ``read_index_entries`` takes them
    stores: Dict[str, str]
    # The rows of its table ``database`` that were read: 1, or 0
    details: int


def parse_indexeddb_sqlite(
    sqlite_path: Path,
    loc: Dict,
    run_id: str,
    excerpt_size: int,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> IndexedDBFile:
    """
    Parse Firefox IndexedDB SQLite file with proper metadata tables.

    Firefox IndexedDB schema (idb/*.sqlite, dom/indexedDB/DBSchema.cpp):
    - database: name, origin, version, etc.
    - object_store: id, name, key_path, auto_increment
    - object_data: object_store_id, key, data
    - index_data, unique_index_data: read by ``read_index_entries``

    The three tables are independent of each other: one that cannot be read
    is reported and costs the others nothing.

    Args:
        sqlite_path: Path to extracted SQLite file
        loc: Location metadata dict
        run_id: Extraction run ID
        excerpt_size: Max value excerpt size
        warning_collector: Optional warning collector
        unread: Takes the parts and rows that could not be read (#233).
            Without it they raise ``PartNotRead``.
        callbacks: Of the run; its log says when the copy was read with an
            open transaction rolled back

    Raises:
        PartNotRead: The file could not be opened, or has none of the three
            tables
    """
    source_file = loc.get("logical_path", str(sqlite_path))

    with open_copy(sqlite_path, callbacks) as conn:
        warn_unknown_schema(
            warning_collector, conn, source_file, "indexeddb",
            known_tables=KNOWN_INDEXEDDB_TABLES, patterns=INDEXEDDB_TABLE_PATTERNS,
            known_columns={
                "object_data": KNOWN_INDEXEDDB_OBJECT_DATA_COLUMNS,
                **{table: KNOWN_INDEXEDDB_INDEX_DATA_COLUMNS for table in INDEXEDDB_INDEX_TABLES},
            },
        )
        old_tables = _old_object_tables(conn, unread)
        if not (has_table(conn, "object_data") or old_tables or has_table(conn, "database") or has_table(conn, "object_store")):
            raise PartNotRead("the file has none of the tables of IndexedDB")

        details = read_all(_database_details(conn, unread), _DATABASE_DETAILS, unread)
        name, version, own_origin = details[0] if details else (None, None, None)
        stores = _store_names(conn, unread)
        entries = read_all(
            _object_entries(conn, run_id, excerpt_size, stores, old_tables, unread), _OBJECT_DATA, unread
        )

    store_names = [store for store in stores.values() if store] if stores else old_tables
    record = bindable_record({
        "run_id": run_id,
        "browser": loc.get("browser", "firefox"),
        "profile": loc.get("profile"),
        # From the folder of the file (storage/default/<origin>/idb/), else
        # as the file's own database table gives it (#139)
        "origin": loc.get("origin") or own_origin or "",
        # The name of the file is all there is of a database without its own
        "database_name": name or PurePosixPath(source_file).stem,
        "database_version": version,
        "object_stores": json.dumps(store_names, ensure_ascii=False) if store_names else None,
        "total_entries": len(entries),
        "source_path": source_file,
        "partition_index": loc.get("partition_index"),
        "user_context_id": container_of_storage_path(source_file),
        "fs_type": loc.get("fs_type"),
        "logical_path": loc.get("logical_path"),
        "forensic_path": loc.get("forensic_path"),
    })
    return IndexedDBFile(record, entries, stores, len(details))


def _database_details(
    conn: sqlite3.Connection, unread: Optional[UnreadParts]
) -> Iterator[Tuple[Optional[str], Any, Optional[str]]]:
    """Name, version and origin of the database; Firefox writes one row."""
    require_tables(conn, "database")
    columns = column_list(table_columns(conn, "database"), ("name", "version", "origin"))
    yield from read_rows(
        conn, f"SELECT {columns} FROM database LIMIT 1", "database",
        lambda row: (row["name"], row["version"], row["origin"]),
        side_texts=("name", "origin"), side_numbers=("version",),
        unread=unread, part=_DATABASE_DETAILS,
    )


def _store_names(conn: sqlite3.Connection, unread: Optional[UnreadParts]) -> Dict[str, str]:
    """Id -> name of the object stores."""
    def rows() -> Iterator[Tuple[str, str]]:
        require_tables(conn, "object_store")
        yield from read_rows(
            conn, "SELECT id, name FROM object_store", "object_store",
            lambda row: (id_key(row["id"]), row["name"] or ""), texts=("name",),
            limit=TextLimit.of(conn), unread=unread, part=_STORE_NAMES,
        )

    return dict(read_all(rows(), _STORE_NAMES, unread))


def _old_object_tables(conn: sqlite3.Connection, unread: Optional[UnreadParts]) -> List[str]:
    """Tables ``object_data_*``, one per object store: read in a file whose
    ``object_data`` is not there or gives no row."""
    return read_all(
        read_rows(
            conn,
            r"SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'object\_data\_%' ESCAPE '\' ",
            "sqlite_master", lambda row: row["name"], texts=("name",), unread=unread, part=_OBJECT_DATA,
        ),
        _OBJECT_DATA, unread,
    )


def _object_entries(
    conn: sqlite3.Connection,
    run_id: str,
    excerpt_size: int,
    stores: Dict[str, str],
    old_tables: List[str],
    unread: Optional[UnreadParts],
) -> Iterator[Dict[str, Any]]:
    """The records of the object stores."""
    limit = TextLimit.of(conn)
    names = TextLimit.of(conn)

    def entry(row: Dict[str, Any], store: str, **more: Any) -> Dict[str, Any]:
        # The name of the store is in every one of its rows
        names.take_size(len(store))
        key, data = row["key"], row["data"]
        # Data is typically BLOB, convert to string excerpt
        if isinstance(data, bytes):
            value = data[:excerpt_size].decode("utf-8", errors="replace")
        else:
            value = str(data) if data else ""
        return bindable_record({
            "run_id": run_id,
            "object_store": store,
            "key": str(key) if key else "",
            "value": value[:excerpt_size],
            "value_type": classify_value_type(value),
            "value_size": len(value.encode("utf-8", errors="replace")),
            **more,
        })

    if not old_tables or has_table(conn, "object_data"):
        found = False
        try:
            require_tables(conn, "object_data")
            for record in read_rows(
                conn, "SELECT object_store_id, key, data FROM object_data", "object_data",
                lambda row: entry(
                    row, stores.get(id_key(row["object_store_id"])) or f"object_store_{row['object_store_id']}"
                ),
                limit=limit, unread=unread, part=_OBJECT_DATA,
            ):
                found = True
                yield record
        except PartNotRead as error:
            if unread is None:
                raise
            unread.add(_OBJECT_DATA, error)
        if found:
            return
    for table in old_tables:
        quoted = '"' + table.replace('"', '""') + '"'
        try:
            yield from read_rows(
                conn, f"SELECT key, data FROM {quoted}", table,
                lambda row, table=table: entry(row, table, notes="source=legacy_table"),
                limit=limit, unread=unread, part=_OBJECT_DATA,
            )
        except PartNotRead as error:
            if unread is None:
                raise
            unread.add(table, error)


# Index rows handed over at once: a database can have several for each record
INDEX_ROWS_PER_BATCH = 10_000
# Characters kept of the name of an object store and of an index. The names
# are repeated in every index row: a long one would fill the disk
INDEX_NAME_LENGTH = 256
# In the notes of every index row, because the encoded text can look like a
# plain one ("20231104" is stored as "31342215")
INDEX_ENCODING_NOTE = "key and value as Firefox encodes them, not decoded"


def read_index_entries(
    sqlite_path: Path,
    run_id: str,
    excerpt_size: int,
    unread: UnreadParts,
    stores: Optional[Dict[str, str]] = None,
) -> Iterator[List[Dict]]:
    """
    The index rows of a Firefox IndexedDB file, in batches of entries for
    indexeddb_entries (#258).

    An index row holds the value a record is found by and the key of that
    record. There is one per record and index, and with ``multiEntry`` one per
    element of an array, so the rows are not collected in one list.

    ``key`` of an entry is the key of the record, as the entry of the record
    has it. ``key`` and ``value`` are in Firefox's own key encoding, given as
    the text of the stored bytes (#144). That encoding adds one to every ASCII
    character ("https" is stored as "iuuqt", dom/indexedDB/Key.cpp), so these
    entries must not be searched for URLs, e-mail addresses or tokens: what a
    search finds there is not in the evidence.

    Args:
        sqlite_path: Path to the copy of the file
        run_id: Extraction run ID
        excerpt_size: Bytes or characters of a key and of a value that are kept
        unread: Takes the rows, tables and names that could not be read
        stores: Names of the object stores as ``parse_indexeddb_sqlite`` read
            them (and reported what it could not read); None: read them here
    """
    try:
        with open_copy(sqlite_path) as conn:
            limit = TextLimit.of(conn)
            names = _index_names(conn, _store_names(conn, unread) if stores is None else stores, unread)
            for table in INDEXEDDB_INDEX_TABLES:
                batch: List[Dict] = []
                try:
                    require_tables(conn, table)
                    for entry in read_rows(
                        conn, f"SELECT index_id, value, object_data_key FROM {table}", table,
                        lambda row, notes=f"source={table}": _index_entry(
                            row, names, run_id, excerpt_size, f"{notes}; {INDEX_ENCODING_NOTE}"
                        ),
                        limit=limit, unread=unread, part=table,
                    ):
                        batch.append(entry)
                        if len(batch) >= INDEX_ROWS_PER_BATCH:
                            yield batch
                            batch = []
                except PartNotRead as error:
                    unread.add(table, error)
                if batch:
                    yield batch
    except PartNotRead as error:
        unread.add("index rows", error)


def _index_entry(
    row: Dict[str, Any], names: Dict[str, str], run_id: str, excerpt_size: int, notes: str
) -> Dict[str, Any]:
    """The entry of a row of ``index_data`` or ``unique_index_data``."""
    index_id, value, object_key = row["index_id"], row["value"], row["object_data_key"]
    if isinstance(object_key, (bytes, str)) and len(object_key) > excerpt_size:
        notes += f"; key cut to {excerpt_size} of {len(object_key)}"
    is_blob = isinstance(value, bytes)
    text = _stored_text(value, excerpt_size)
    return bindable_record({
        "run_id": run_id,
        "object_store": names.get(id_key(index_id)) or f"index_{_cut_name(index_id)}",
        "key": _stored_text(object_key, excerpt_size),
        "value": text,
        "value_type": "blob" if is_blob else classify_value_type(text),
        "value_size": len(value) if is_blob else len(text.encode("utf-8", errors="replace")),
        "notes": notes,
    })


def _index_names(conn: sqlite3.Connection, stores: Dict[str, str], unread: UnreadParts) -> Dict[str, str]:
    """Id of an index -> its object store and its name, as one text."""
    part = "names of the indexes"

    def index_name(row: Dict[str, Any]) -> Tuple[str, str]:
        store_id = row["object_store_id"]
        store = stores.get(id_key(store_id)) or f"object_store_{store_id}"
        return id_key(row["id"]), f"{_cut_name(store)} (index {_cut_name(row['name'])})"

    def rows() -> Iterator[Tuple[str, str]]:
        require_tables(conn, "object_store_index")
        yield from read_rows(
            conn, "SELECT id, object_store_id, name FROM object_store_index", "object_store_index",
            index_name, texts=("name",), unread=unread, part=part,
        )

    return dict(read_all(rows(), part, unread))


def _cut_name(name: Any) -> str:
    text = str(name)
    if len(text) <= INDEX_NAME_LENGTH:
        return text
    return f"{text[:INDEX_NAME_LENGTH]}… (cut, {len(text)} characters)"


def _stored_text(value: Any, limit: int) -> str:
    """A key of Firefox as text: bytes as Python writes them, as the entry of
    a record has its key, so that the two can be matched."""
    if value is None:
        return ""
    if isinstance(value, bytes):
        return str(value[:limit])
    return str(value)[:limit]
