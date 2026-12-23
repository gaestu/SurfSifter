"""
ESE (Extensible Storage Engine) database reader wrapper.

Provides a unified interface for reading ESE databases (WebCacheV01.dat, etc.)
using available Python libraries:

1. libesedb-python (preferred) - C library bindings, fast and mature
2. dissect.esedb - Pure Python, good fallback
3. External esedbexport tool - Last resort fallback

ESE (aka JET Blue) is Microsoft's embedded database engine used by:
- Internet Explorer / Edge WebCache
- Windows Search index
- Active Directory (NTDS.dit)
- SRUM database
- Exchange databases

Usage:
    from extractors.browser.ie_legacy._ese_reader import (
        ESEReader,
        ESETable,
        ESERecord,
        ESE_AVAILABLE,
    )

    if not ESE_AVAILABLE:
        # Handle missing dependency
        pass

    # Open database
    with ESEReader("/path/to/WebCacheV01.dat") as db:
        # List tables
        for table_name in db.tables():
            print(f"Table: {table_name}")

        # Read table
        for record in db.read_table("Containers"):
            print(record["Name"], record["Url"])
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, TypeVar, Union

from core.logging import get_logger
from extractors._shared.unread_parts import PartNotRead, RowsNotRead, UnreadParts


LOGGER = get_logger("extractors.browser.ie_legacy.ese_reader")

T = TypeVar("T")


# ============================================================================
# Library Detection
# ============================================================================

ESE_LIBRARY: Optional[str] = None
ESE_AVAILABLE: bool = False

# Try libesedb-python first (C library, fastest)
try:
    import pyesedb  # libesedb-python uses this module name
    ESE_LIBRARY = "libesedb"
    ESE_AVAILABLE = True
    LOGGER.debug("ESE library available: libesedb-python (pyesedb)")
except ImportError:
    pass

# Try dissect.esedb as fallback
if not ESE_AVAILABLE:
    try:
        from dissect import esedb as dissect_esedb
        ESE_LIBRARY = "dissect"
        ESE_AVAILABLE = True
        LOGGER.debug("ESE library available: dissect.esedb")
    except ImportError:
        pass

if not ESE_AVAILABLE:
    LOGGER.info(
        "No ESE library available. Install libesedb-python or dissect.esedb "
        "to enable Internet Explorer/Legacy Edge extraction."
    )


# ============================================================================
# Data Classes
# ============================================================================

@dataclass
class ESEColumn:
    """ESE table column definition."""
    name: str
    type: str  # text, integer, binary, currency, datetime, guid, etc.
    index: int


@dataclass
class ESERecord:
    """
    A single record (row) from an ESE table.

    Acts as a dictionary-like object for field access.
    """
    table_name: str
    values: Dict[str, Any] = field(default_factory=dict)
    # Columns whose value could not be read (None in ``values``), with the error
    unread: Dict[str, str] = field(default_factory=dict)

    def __getitem__(self, key: str) -> Any:
        return self.values.get(key)

    def __contains__(self, key: str) -> bool:
        return key in self.values

    def get(self, key: str, default: Any = None) -> Any:
        return self.values.get(key, default)

    def keys(self) -> List[str]:
        return list(self.values.keys())

    def items(self):
        return self.values.items()

    def count_unread(self, columns: Sequence[str], counter: RowsNotRead) -> None:
        """Count the values of ``columns`` that could not be read."""
        for column in columns:
            if column in self.unread:
                counter.add(PartNotRead(f"{column} could not be read: {self.unread[column]}"))


@dataclass
class ESETable:
    """ESE table metadata."""
    name: str
    columns: List[ESEColumn] = field(default_factory=list)
    record_count: int = 0


# ============================================================================
# ESE Reader (Abstract Interface)
# ============================================================================

class ESEReader:
    """
    Unified ESE database reader.

    Automatically uses the best available library (libesedb or dissect).
    Provides a consistent interface regardless of backend.

    Usage:
        with ESEReader("/path/to/WebCacheV01.dat") as db:
            for record in db.read_table("Containers"):
                print(record["Name"])
    """

    def __init__(self, path: Union[str, Path]):
        """
        Initialize ESE reader.

        Args:
            path: Path to ESE database file

        Raises:
            ImportError: If no ESE library is available
            FileNotFoundError: If database file doesn't exist
        """
        if not ESE_AVAILABLE:
            raise ImportError(
                "No ESE library available. Install libesedb-python or dissect.esedb: "
                "pip install libesedb-python"
            )

        self.path = Path(path)
        if not self.path.exists():
            raise FileNotFoundError(f"ESE database not found: {self.path}")

        self._db = None
        self._backend = ESE_LIBRARY

    def __enter__(self) -> "ESEReader":
        self.open()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def open(self) -> None:
        """Open the ESE database."""
        if self._backend == "libesedb":
            self._db = pyesedb.file()
            self._db.open(str(self.path))
        elif self._backend == "dissect":
            self._db = dissect_esedb.EseDB(self.path)
        else:
            raise RuntimeError(f"Unknown ESE backend: {self._backend}")

        LOGGER.debug("Opened ESE database: %s (backend=%s)", self.path.name, self._backend)

    def close(self) -> None:
        """Close the ESE database."""
        if self._db is not None:
            if self._backend == "libesedb":
                self._db.close()
            # dissect.esedb doesn't need explicit close
            self._db = None

    def tables(self) -> List[str]:
        """
        Get list of table names in the database.

        Returns:
            List of table names
        """
        if self._db is None:
            raise RuntimeError("Database not open")

        if self._backend == "libesedb":
            return [
                self._db.get_table(i).name
                for i in range(self._db.number_of_tables)
            ]
        elif self._backend == "dissect":
            return list(self._db.tables())

        return []

    def get_table_info(self, table_name: str) -> Optional[ESETable]:
        """
        Get metadata for a specific table.

        Args:
            table_name: Name of the table

        Returns:
            ESETable with column definitions, or None if table not found
        """
        if self._db is None:
            raise RuntimeError("Database not open")

        if self._backend == "libesedb":
            table = self._get_libesedb_table(table_name)
            if table is None:
                return None

            columns = []
            for i in range(table.number_of_columns):
                col = table.get_column(i)
                columns.append(ESEColumn(
                    name=col.name,
                    type=self._libesedb_column_type(col.type),
                    index=i,
                ))

            return ESETable(
                name=table_name,
                columns=columns,
                record_count=table.number_of_records,
            )

        elif self._backend == "dissect":
            try:
                table = self._db.table(table_name)
                columns = []
                for i, col in enumerate(table.columns):
                    columns.append(ESEColumn(
                        name=col.name,
                        type=str(col.type),
                        index=i,
                    ))
                return ESETable(
                    name=table_name,
                    columns=columns,
                    record_count=len(list(table.records())),  # May be slow
                )
            except KeyError:
                return None

        return None

    def read_table(
        self,
        table_name: str,
        columns: Optional[List[str]] = None,
        limit: Optional[int] = None,
        *,
        unread_records: Optional[RowsNotRead] = None,
    ) -> Iterator[ESERecord]:
        """
        Read records from a table.

        A value that cannot be read is None and named in ``ESERecord.unread``.
        A table whose pages are overwritten with zeros is read as one without
        a record: the library gives no error for it.

        Args:
            table_name: Name of the table to read
            columns: Optional list of column names to include (None = all)
            limit: Optional maximum number of records to return
            unread_records: Counts the records that cannot be read; they are
                left out. Without it such a record raises ``PartNotRead``

        Yields:
            ESERecord objects with field values

        Raises:
            PartNotRead: The database has no such table, the table cannot be
                read, or reading stopped after some records
        """
        if self._db is None:
            raise RuntimeError("Database not open")

        if self._backend == "libesedb":
            yield from self._read_table_libesedb(table_name, columns, limit, unread_records)
        elif self._backend == "dissect":
            yield from self._read_table_dissect(table_name, columns, limit, unread_records)

    # ========================================================================
    # libesedb Backend Implementation
    # ========================================================================

    def _get_libesedb_table(self, table_name: str):
        """Get table by name from libesedb."""
        for i in range(self._db.number_of_tables):
            table = self._db.get_table(i)
            if table.name == table_name:
                return table
        return None

    def _read_table_libesedb(
        self,
        table_name: str,
        columns: Optional[List[str]],
        limit: Optional[int],
        unread_records: Optional[RowsNotRead] = None,
    ) -> Iterator[ESERecord]:
        """Read table using libesedb backend."""
        try:
            table = self._get_libesedb_table(table_name)
            if table is not None:
                # Build column name -> index mapping
                col_map = {}
                for i in range(table.number_of_columns):
                    col = table.get_column(i)
                    col_map[col.name] = (i, col)
                number_of_records = table.number_of_records
        except Exception as error:
            raise PartNotRead(f"the table {table_name} could not be read: {error}") from error
        if table is None:
            raise PartNotRead(f"the database has no table {table_name}")

        # Determine which columns to read
        if columns is None:
            read_columns = list(col_map.keys())
        else:
            read_columns = [c for c in columns if c in col_map]

        count = 0
        for i in range(number_of_records):
            if limit is not None and count >= limit:
                break

            try:
                record = table.get_record(i)
            except Exception as error:
                if unread_records is None:
                    raise PartNotRead(
                        f"record {i} of {table_name} could not be read: {error}", rows_read=i
                    ) from error
                unread_records.add(error)
                continue

            result = ESERecord(table_name=table_name)
            for col_name in read_columns:
                col_idx, col_def = col_map[col_name]
                try:
                    result.values[col_name] = self._get_libesedb_value(record, col_idx, col_def)
                except Exception as e:
                    LOGGER.debug(
                        "Failed to read column %s in record %d: %s",
                        col_name, i, e
                    )
                    result.values[col_name] = None
                    result.unread[col_name] = str(e)

            yield result
            count += 1

    def _get_libesedb_value(self, record, col_idx: int, col_def) -> Any:
        """Extract value from libesedb record."""
        col_type = col_def.type
        text = col_type in (pyesedb.column_types.TEXT, pyesedb.column_types.LARGE_TEXT)

        # A long text or binary value lies outside the record, which holds
        # its key only: get_value_data would give the key as if it were the
        # value (#233). libesedb raises for a key of 8 bytes, which it does
        # not support; the value is then one that could not be read.
        if record.is_long_value(col_idx):
            long_value = record.get_value_data_as_long_value(col_idx)
            return long_value.get_data_as_string() if text else long_value.get_data()

        # Check for NULL
        if record.get_value_data(col_idx) is None:
            return None

        # Text types
        if text:
            return record.get_value_data_as_string(col_idx)

        # Integer types
        if col_type == pyesedb.column_types.INTEGER_8BIT_UNSIGNED:
            data = record.get_value_data(col_idx)
            return int.from_bytes(data, 'little', signed=False) if data else None

        if col_type == pyesedb.column_types.INTEGER_16BIT_SIGNED:
            data = record.get_value_data(col_idx)
            return int.from_bytes(data, 'little', signed=True) if data else None

        if col_type == pyesedb.column_types.INTEGER_16BIT_UNSIGNED:
            data = record.get_value_data(col_idx)
            return int.from_bytes(data, 'little', signed=False) if data else None

        if col_type == pyesedb.column_types.INTEGER_32BIT_SIGNED:
            return record.get_value_data_as_integer(col_idx)

        if col_type == pyesedb.column_types.INTEGER_32BIT_UNSIGNED:
            data = record.get_value_data(col_idx)
            return int.from_bytes(data, 'little', signed=False) if data else None

        if col_type == pyesedb.column_types.INTEGER_64BIT_SIGNED:
            # pyesedb doesn't have get_value_data_as_long_integer, read raw bytes
            data = record.get_value_data(col_idx)
            return int.from_bytes(data, 'little', signed=True) if data else None

        # Currency (64-bit, often used for timestamps)
        if col_type == pyesedb.column_types.CURRENCY:
            # Currency is a 64-bit signed integer (used for timestamps)
            data = record.get_value_data(col_idx)
            return int.from_bytes(data, 'little', signed=True) if data else None

        # Floating point
        if col_type == pyesedb.column_types.FLOAT_32BIT:
            return record.get_value_data_as_floating_point(col_idx)

        if col_type == pyesedb.column_types.DOUBLE_64BIT:
            return record.get_value_data_as_floating_point(col_idx)

        # Date/Time (OLE Automation date)
        if col_type == pyesedb.column_types.DATE_TIME:
            return record.get_value_data_as_floating_point(col_idx)

        # Binary
        if col_type in (pyesedb.column_types.BINARY_DATA, pyesedb.column_types.LARGE_BINARY_DATA):
            return record.get_value_data(col_idx)

        # GUID
        if col_type == pyesedb.column_types.GUID:
            data = record.get_value_data(col_idx)
            if data and len(data) == 16:
                import uuid
                return str(uuid.UUID(bytes_le=data))
            return None

        # Boolean
        if col_type == pyesedb.column_types.BOOLEAN:
            data = record.get_value_data(col_idx)
            return bool(data[0]) if data else None

        # Default: return raw bytes
        return record.get_value_data(col_idx)

    def _libesedb_column_type(self, type_code: int) -> str:
        """Convert libesedb column type code to string."""
        type_map = {
            pyesedb.column_types.NULL: "null",
            pyesedb.column_types.BOOLEAN: "boolean",
            pyesedb.column_types.INTEGER_8BIT_UNSIGNED: "uint8",
            pyesedb.column_types.INTEGER_16BIT_SIGNED: "int16",
            pyesedb.column_types.INTEGER_16BIT_UNSIGNED: "uint16",
            pyesedb.column_types.INTEGER_32BIT_SIGNED: "int32",
            pyesedb.column_types.INTEGER_32BIT_UNSIGNED: "uint32",
            pyesedb.column_types.CURRENCY: "currency",
            pyesedb.column_types.FLOAT_32BIT: "float32",
            pyesedb.column_types.DOUBLE_64BIT: "float64",
            pyesedb.column_types.DATE_TIME: "datetime",
            pyesedb.column_types.BINARY_DATA: "binary",
            pyesedb.column_types.TEXT: "text",
            pyesedb.column_types.LARGE_BINARY_DATA: "large_binary",
            pyesedb.column_types.LARGE_TEXT: "large_text",
            pyesedb.column_types.INTEGER_64BIT_SIGNED: "int64",
            pyesedb.column_types.GUID: "guid",
        }
        return type_map.get(type_code, f"unknown({type_code})")

    # ========================================================================
    # dissect.esedb Backend Implementation
    # ========================================================================

    def _read_table_dissect(
        self,
        table_name: str,
        columns: Optional[List[str]],
        limit: Optional[int],
        unread_records: Optional[RowsNotRead] = None,
    ) -> Iterator[ESERecord]:
        """Read table using dissect.esedb backend."""
        try:
            table = self._db.table(table_name)
        except KeyError:
            raise PartNotRead(f"the database has no table {table_name}") from None

        # Get column names
        all_columns = [col.name for col in table.columns]
        if columns is None:
            read_columns = all_columns
        else:
            read_columns = [c for c in columns if c in all_columns]

        count = 0
        records = iter(table.records())
        while limit is None or count < limit:
            # The library reads the records one after the other: after an
            # error there is no next one (``unread_records`` stays unused)
            try:
                record = next(records)
            except StopIteration:
                return
            except Exception as error:
                raise PartNotRead(
                    f"reading {table_name} stopped after {count} record(s): {error}",
                    rows_read=count,
                ) from error

            result = ESERecord(table_name=table_name)
            for col_name in read_columns:
                try:
                    result.values[col_name] = getattr(record, col_name, None)
                except Exception as e:
                    LOGGER.debug(
                        "Failed to read column %s: %s",
                        col_name, e
                    )
                    result.values[col_name] = None
                    result.unread[col_name] = str(e)

            yield result
            count += 1


# ============================================================================
# WebCache-Specific Helpers
# ============================================================================

class WebCacheReader(ESEReader):
    """
    Specialized reader for IE/Edge WebCacheV01.dat.

    Provides helper methods for common WebCache operations.
    """

    def get_containers(self, *, unread: Optional[UnreadParts] = None) -> List[Dict[str, Any]]:
        """
        Get list of containers from the Containers table.

        Args:
            unread: Counts the records that cannot be read, or whose id or
                name cannot: containers that are then not known. Without it
                such a record raises ``PartNotRead``

        Returns:
            List of container metadata dicts; ``unread`` holds the columns
            whose value could not be read, with the error

        Raises:
            PartNotRead: The database has no table ``Containers`` (every
                WebCache has it) with these columns, or it cannot be read
        """
        unread_records = unread.rows("Containers", "record(s)") if unread is not None else None
        containers = []
        for record in self.read_table("Containers", unread_records=unread_records):
            try:
                for name in ("ContainerId", "Name"):
                    _require_value(record, name)
            except _ValueNotRead as error:
                if unread_records is None:
                    raise
                unread_records.add(error)
                continue
            containers.append({
                "container_id": record.get("ContainerId"),
                "name": record.get("Name"),
                "directory": record.get("Directory"),
                "secure_directories": record.get("SecureDirectories"),
                "partition_id": record.get("PartitionId"),
                "unread": record.unread,
            })
        return containers


class _ValueNotRead(PartNotRead):
    """One value of a record could not be read."""


def _require_value(record: ESERecord, column: str) -> None:
    """Raise ``PartNotRead`` when the table has no such column, and
    ``_ValueNotRead`` when the value of the record could not be read."""
    if column in record.unread:
        raise _ValueNotRead(f"{column} could not be read: {record.unread[column]}")
    if column not in record:
        raise PartNotRead(f"the table {record.table_name} has no column {column}")


def read_containers(
    reader: WebCacheReader,
    containers: Sequence[Dict[str, Any]],
    columns: Sequence[str],
    convert: Callable[[ESERecord, Dict[str, Any]], Optional[T]],
    unread: UnreadParts,
    callbacks: Any,
) -> List[T]:
    """
    The records of some containers of a WebCache, each through ``convert``.

    What cannot be read is added to ``unread``, and the rest is read: a whole
    container, a record, or a value of ``columns`` (its record is kept, with
    None for the value; without its ``Url`` a record is left out).

    A container that is listed and has no table is no error: databases that
    were closed cleanly have such containers too (#233). The log of the run
    names it.

    Args:
        reader: The open WebCache
        containers: The containers to read, of ``get_containers``
        columns: The columns ``convert`` uses besides ``Url``; no other is
            read.
        convert: Makes the row of a record and its container; None for a
            record that gives no row. What it raises is a record that cannot
            be used
        unread: Takes what could not be read
        callbacks: Callbacks of the run

    Raises:
        PartNotRead: Something could not be read and no record was
    """
    result: List[T] = []
    tables = set(reader.tables())
    for container in containers:
        table_name = f"Container_{container.get('container_id')}"
        name = f"{table_name} ({container.get('name')})"
        if table_name not in tables:
            callbacks.on_log(f"The container {name} has no table: nothing to read", "info")
            continue

        callbacks.on_log(f"Reading {name}", "info")
        unread_records = unread.rows(name, "record(s)")
        try:
            for record in reader.read_table(
                table_name, ["Url", *columns], unread_records=unread_records
            ):
                try:
                    _require_value(record, "Url")
                except _ValueNotRead as error:
                    unread_records.add(error)
                    continue
                try:
                    row = convert(record, container)
                except Exception as error:
                    unread_records.add(error)
                    continue
                if row is None:
                    continue
                result.append(row)
                record.count_unread(columns, unread.rows(name, "value(s) of kept records"))
        except PartNotRead as error:
            unread.add(name, error)
    unread.raise_if_nothing(result)
    return result


def check_ese_available() -> tuple[bool, str]:
    """
    Check if ESE parsing is available.

    Returns:
        Tuple of (is_available, library_name_or_error_message)
    """
    if ESE_AVAILABLE:
        return True, ESE_LIBRARY
    else:
        return False, "No ESE library available. Install: pip install libesedb-python or pip install dissect.esedb"
