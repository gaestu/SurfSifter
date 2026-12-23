"""
Chromium Autofill Parser Modules

This module contains parser functions for each artifact type extracted from
Chromium Web Data and Login Data databases. Each parser:

1. Checks if the target table exists; one that every version of Chromium has
   and that is not there is a part that could not be read
2. Discovers unknown columns for schema warnings
3. Parses records with proper timestamp conversion
4. Returns the parsed records

What could not be read goes to ``unread`` (#233), and the records that were
read are returned; without ``unread`` a parser raises ``PartNotRead``.

All parsers accept an optional ExtractionWarningCollector to report:
- Unknown columns in known tables
- Unknown enum/token values
- Parse errors

Initial implementation with schema warning support
"""

from __future__ import annotations

import sqlite3
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence, Set, Tuple, TypeVar, TYPE_CHECKING

from ...._shared.timestamps import unix_to_datetime, webkit_to_iso
from ...._shared.unread_parts import (
    PartNotRead,
    UnreadParts,
    column_list,
    has_table,
    read_all,
    read_rows,
    require_tables,
    table_columns,
)
from ._schemas import (
    # Token type mapping
    TOKEN_TYPES,
    get_token_type_name,
    # Known column sets
    KNOWN_AUTOFILL_COLUMNS,
    KNOWN_AUTOFILL_PROFILES_COLUMNS,
    KNOWN_CREDIT_CARDS_COLUMNS,
    KNOWN_LOCAL_IBANS_COLUMNS,
    KNOWN_MASKED_IBANS_COLUMNS,
    KNOWN_LOGINS_COLUMNS,
    KNOWN_KEYWORDS_COLUMNS,
    KNOWN_TOKEN_TABLE_COLUMNS,
    KNOWN_EDGE_AUTOFILL_FIELD_VALUES_COLUMNS,
    KNOWN_EDGE_FIELD_CLIENT_INFO_COLUMNS,
    KNOWN_EDGE_AUTOFILL_BLOCK_LIST_COLUMNS,
    # Edge enum mappings
    EDGE_BLOCK_VALUE_TYPES,
    EDGE_ATTRIBUTE_FLAGS,
    get_block_value_type_name,
    get_attribute_flag_name,
    # Table lists
    ADDRESS_TOKEN_TABLES,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector

from core.logging import get_logger

LOGGER = get_logger("extractors.browser.chromium.autofill._parsers")

T = TypeVar("T")


# =============================================================================
# Helper Functions
# =============================================================================

def _table_rows(
    conn: sqlite3.Connection,
    table: str,
    convert: Callable[[Dict[str, Any]], T],
    *,
    part: str,
    unread: Optional[UnreadParts],
    known_columns: Set[str],
    artifact_type: str,
    source_file: str,
    warning_collector: Optional["ExtractionWarningCollector"],
    needed: Sequence[str] = (),
    texts: Sequence[str] = (),
    side_texts: Sequence[str] = (),
    side_numbers: Sequence[str] = (),
    side_values: Sequence[str] = (),
    blobs: Sequence[str] = (),
    others: Sequence[str] = (),
) -> Iterator[T]:
    """
    The records ``convert`` makes of the rows of ``table``.

    The row holds the columns named here that the table has; one that it does
    not have (versions of Chromium differ) is no key of the row: a record
    without the key gets the default of the evidence table, one with None
    gets NULL (so this is not ``column_list``). ``needed``
    are columns every version has: without one the query fails. For
    ``texts``, ``side_texts``, ``side_numbers`` and ``side_values`` see ``read_rows``;
    ``blobs`` come as bytes, whatever the table declares, and ``others``
    as they are.

    Raises:
        PartNotRead: The file has no such table, or it could not be read
    """
    require_tables(conn, table)
    columns = table_columns(conn, table)
    _warn_unknown_columns(conn, table, known_columns, source_file, artifact_type, warning_collector)

    def there(names: Sequence[str]) -> List[str]:
        return [name for name in names if name in columns or name in needed]

    selected = [
        *there([*texts, *side_texts, *side_numbers, *side_values, *others]),
        *(f"CAST({name} AS BLOB) AS {name}" for name in there(blobs)),
    ]
    if not selected:
        raise PartNotRead(f"the table {table} has none of the columns that are read")
    yield from read_rows(
        conn, f"SELECT {', '.join(selected)} FROM {table}", table, convert,
        texts=there(texts), side_texts=there(side_texts), side_numbers=there(side_numbers),
        side_values=there(side_values),
        unread=unread, part=part,
    )


def _optional_table_rows(
    conn: sqlite3.Connection, table: str, convert: Callable[[Dict[str, Any]], T], **options: Any
) -> Iterator[T]:
    """``_table_rows`` of a table that not every version of the browser has:
    without it there is nothing to read."""
    if has_table(conn, table):
        yield from _table_rows(conn, table, convert, **options)


def _warn_unknown_columns(
    conn: sqlite3.Connection,
    table_name: str,
    known_columns: Set[str],
    source_file: str,
    artifact_type: str,
    warning_collector: Optional["ExtractionWarningCollector"],
) -> None:
    """Warn about the columns of a table that are not known."""
    if not warning_collector:
        return
    # Import here to avoid circular imports
    from extractors._shared.extraction_warnings import discover_unknown_columns

    for col_info in discover_unknown_columns(conn, table_name, known_columns):
        warning_collector.add_unknown_column(
            table_name=table_name,
            column_name=col_info["name"],
            column_type=col_info["type"],
            source_file=source_file,
            artifact_type=artifact_type,
        )


def _provenance(
    browser: str, file_entry: Dict[str, Any], run_id: str, discovered_by: str
) -> Dict[str, Any]:
    """Where a record comes from: the same columns in every table."""
    return {
        "browser": browser,
        "profile": file_entry.get("profile"),
        "run_id": run_id,
        "source_path": file_entry["logical_path"],
        "discovered_by": discovered_by,
        "partition_index": file_entry.get("partition_index"),
        "fs_type": file_entry.get("fs_type"),
        "logical_path": file_entry["logical_path"],
        "forensic_path": file_entry.get("forensic_path"),
    }


def _webkit_times(row: Dict[str, Any], *columns: str) -> Dict[str, Optional[str]]:
    """``<column>_utc`` for each of the WebKit times the row has; no entry
    for a time that is 0 or empty."""
    return {f"{column}_utc": webkit_to_iso(row[column]) for column in columns if row.get(column)}


def track_and_warn_unknown_values(
    known_mapping: Dict[int, str],
    found_values: Set[int],
    value_name: str,
    source_file: str,
    artifact_type: str,
    warning_collector: Optional["ExtractionWarningCollector"],
    table_name: Optional[str] = None,
) -> None:
    """Track unknown enum values and add warnings."""
    if not warning_collector or not found_values:
        return

    from extractors._shared.extraction_warnings import track_unknown_values

    unknown = track_unknown_values(known_mapping, found_values)
    for value in unknown:
        if value_name == "TOKEN_TYPE":
            warning_collector.add_unknown_token_type(
                token_type=value,
                source_file=source_file,
                artifact_type=artifact_type,
                table_name=table_name,
            )
        else:
            warning_collector.add_unknown_enum_value(
                enum_name=value_name,
                value=value,
                source_file=source_file,
                artifact_type=artifact_type,
                context={"table": table_name} if table_name else None,
            )


# =============================================================================
# Autofill Table Parser
# =============================================================================

def parse_autofill_table(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """Parse Chromium autofill table (name-value pairs from web forms); every
    version has it."""
    provenance = _provenance(browser, file_entry, run_id, discovered_by)

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        if row["name"] is None:
            raise TypeError("name is NULL")
        found = {**provenance, "name": row["name"], "value": row["value"]}
        found.update(_webkit_times(row, "date_created", "date_last_used"))
        if "count" in row:
            found["count"] = row["count"]
        return found

    part = "autofill entries"
    return read_all(_table_rows(
        conn, "autofill", record, part=part, unread=unread,
        known_columns=KNOWN_AUTOFILL_COLUMNS, artifact_type="autofill",
        source_file=file_entry.get("logical_path", ""), warning_collector=warning_collector,
        needed=("name", "value"),
        texts=("name",), side_texts=("value",), side_numbers=("date_created", "date_last_used", "count"),
    ), part, unread)


# =============================================================================
# Autofill Profiles Table Parser
# =============================================================================

def parse_autofill_profiles_table(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """Parse Chromium autofill_profiles table (legacy address storage); newer
    versions do not have it."""
    provenance = _provenance(browser, file_entry, run_id, discovered_by)
    texts = ("guid", "full_name", "company_name", "street_address", "city", "state", "zipcode", "country_code")

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        found = {**provenance, "guid": row.get("guid")}
        found.update((col, row[col]) for col in (*texts, "use_count") if col in row)
        found.update(_webkit_times(row, "date_modified", "use_date"))
        return found

    part = "address profiles"
    return read_all(_optional_table_rows(
        conn, "autofill_profiles", record, part=part, unread=unread,
        known_columns=KNOWN_AUTOFILL_PROFILES_COLUMNS, artifact_type="autofill_profiles",
        source_file=file_entry.get("logical_path", ""), warning_collector=warning_collector,
        side_texts=texts, side_numbers=("use_count", "date_modified", "use_date"),
    ), part, unread)


# =============================================================================
# Credit Cards Table Parser
# =============================================================================

def parse_credit_cards_table(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """Parse Chromium credit_cards table; every version has it."""
    provenance = _provenance(browser, file_entry, run_id, discovered_by)
    texts = ("guid", "name_on_card", "nickname")
    numbers = ("expiration_month", "expiration_year", "use_count")

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        found = {**provenance, "guid": row.get("guid")}
        found.update((col, row[col]) for col in (*texts, *numbers, "card_number_encrypted") if col in row)
        found.update(_webkit_times(row, "date_modified", "use_date"))
        return found

    part = "credit cards"
    return read_all(_table_rows(
        conn, "credit_cards", record, part=part, unread=unread,
        known_columns=KNOWN_CREDIT_CARDS_COLUMNS, artifact_type="credit_cards",
        source_file=file_entry.get("logical_path", ""), warning_collector=warning_collector,
        side_texts=texts, side_numbers=(*numbers, "date_modified", "use_date"),
        blobs=("card_number_encrypted",),
    ), part, unread)


# =============================================================================
# IBAN Tables Parser
# =============================================================================

def parse_iban_table(
    conn: sqlite3.Connection,
    table_name: str,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """Parse Chromium IBAN table (local_ibans or masked_ibans); not every
    version has them."""
    provenance = _provenance(browser, file_entry, run_id, discovered_by)
    texts = ("guid", "nickname", "value", "prefix", "suffix")
    numbers = ("instrument_id", "length", "use_count")

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        found = {**provenance, "source_table": table_name}
        found.update((col, row[col]) for col in (*texts, *numbers) if col in row)
        if row.get("value_encrypted"):
            found["value_encrypted"] = row["value_encrypted"]
        found.update(_webkit_times(row, "use_date", "date_modified"))
        return found

    part = f"IBANs ({table_name})"
    return read_all(_optional_table_rows(
        conn, table_name, record, part=part, unread=unread,
        known_columns=(
            KNOWN_LOCAL_IBANS_COLUMNS if table_name == "local_ibans" else KNOWN_MASKED_IBANS_COLUMNS
        ),
        artifact_type="autofill_ibans",
        source_file=file_entry.get("logical_path", ""), warning_collector=warning_collector,
        side_texts=texts, side_numbers=("length", "use_count", "use_date", "date_modified"),
        blobs=("value_encrypted",), side_values=("instrument_id",),
    ), part, unread)


def parse_iban_tables(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse all Chromium IBAN tables.

    Returns:
        Combined list of parsed IBAN records from local and masked tables.
    """
    all_records: List[Dict[str, Any]] = []
    for table_name in ("local_ibans", "masked_ibans"):
        all_records.extend(
            parse_iban_table(
                conn,
                table_name,
                browser,
                file_entry,
                run_id,
                discovered_by,
                warning_collector=warning_collector,
                unread=unread,
            )
        )
    return all_records


# =============================================================================
# Keywords (Search Engines) Table Parser
# =============================================================================

def parse_keywords_table(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """Parse Chromium keywords table (search engines); every version has it."""
    provenance = _provenance(browser, file_entry, run_id, discovered_by)
    texts = ("short_name", "keyword", "url", "favicon_url", "suggest_url")
    more_texts = ("new_tab_url", "image_url", "search_url_post_params")

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        found = {**provenance, **{col: row.get(col) for col in (*texts, "prepopulate_id")}}
        found.update((col, row[col]) for col in ("usage_count", "is_active", *more_texts) if col in row)
        found.update(_webkit_times(row, "date_created", "last_modified", "last_visited"))
        if "suggestions_url_post_params" in row:
            found["suggest_url_post_params"] = row["suggestions_url_post_params"]
        return found

    part = "search engines"
    not_read_before = len(unread.reasons) if unread is not None else 0
    records = read_all(_table_rows(
        conn, "keywords", record, part=part, unread=unread,
        known_columns=KNOWN_KEYWORDS_COLUMNS, artifact_type="search_engines",
        source_file=file_entry.get("logical_path", ""), warning_collector=warning_collector,
        side_texts=(*texts, *more_texts, "suggestions_url_post_params"),
        side_numbers=(
            "prepopulate_id", "usage_count", "is_active", "date_created", "last_modified", "last_visited",
        ),
    ), part, unread)

    # Mark likely default based on usage (heuristic); not when something of
    # the table was not read: it can be the most used one or its count
    if records and (unread is None or len(unread.reasons) == not_read_before):
        max_usage = max((r.get("usage_count") or 0) for r in records)
        for r in records:
            if (r.get("usage_count") or 0) == max_usage and max_usage > 0:
                r["is_default"] = 1

    return records


# =============================================================================
# Token Table Parser (Modern Chromium Addresses)
# =============================================================================

def _load_parent_table_metadata(
    conn: sqlite3.Connection,
    parent_table: str,
    unread: Optional[UnreadParts],
) -> Dict[str, Dict[str, Any]]:
    """
    Load parent-table usage metadata keyed by guid.

    Returns:
        Dict[guid, {"parent_use_count", "parent_use_date_utc", "parent_date_modified_utc"}];
        empty when the version has no such table
    """
    part = f"use of the addresses ({parent_table})"

    def rows() -> Iterator[Tuple[str, Dict[str, Any]]]:
        if not has_table(conn, parent_table):
            return
        columns = table_columns(conn, parent_table)
        if "guid" not in columns:
            return
        numbers = ("use_count", "use_date", "date_modified")
        yield from read_rows(
            conn, f"SELECT guid, {column_list(columns, numbers)} FROM {parent_table}", parent_table,
            _parent_metadata, texts=("guid",), side_numbers=numbers, unread=unread, part=part,
        )

    return {guid: metadata for guid, metadata in read_all(rows(), part, unread) if guid}


def _parent_metadata(row: Dict[str, Any]) -> Tuple[str, Dict[str, Any]]:
    metadata = {f"parent_{name}": value for name, value in _webkit_times(row, "use_date", "date_modified").items()}
    return row["guid"], {**metadata, "parent_use_count": row["use_count"]}


def parse_token_table(
    conn: sqlite3.Connection,
    parent_table: str,
    token_table: str,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse a token-based address table (e.g., address_type_tokens); not every
    version has it.

    A token whose parent row could not be read is kept without the use count
    and the times of the address.
    """
    source_file = file_entry.get("logical_path", "")
    found_token_types: Set[int] = set()

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        guid = row.get("guid")
        if not guid:
            raise ValueError("guid is empty")
        token_type = row.get("type", 0)
        if not isinstance(token_type, int):
            raise TypeError(f"type is {type(token_type).__name__}, not an integer")
        found_token_types.add(token_type)
        return {
            "browser": browser,
            "profile": file_entry.get("profile"),
            "guid": guid,
            "token_type": token_type,
            "token_type_name": get_token_type_name(token_type),
            "token_value": row.get("value"),
            "source_table": token_table,
            "parent_table": parent_table,
            "run_id": run_id,
            "source_path": file_entry["logical_path"],
            "discovered_by": discovered_by,
        }

    part = f"address details ({token_table})"
    records = read_all(_optional_table_rows(
        conn, token_table, record, part=part, unread=unread,
        known_columns=KNOWN_TOKEN_TABLE_COLUMNS, artifact_type="autofill_profile_tokens",
        source_file=source_file, warning_collector=warning_collector,
        texts=("guid",), side_texts=("value",), others=("type",),
    ), part, unread)
    if records:
        parents = _load_parent_table_metadata(conn, parent_table, unread)
        for found in records:
            parent = parents.get(found["guid"], {})
            for name in ("parent_use_count", "parent_use_date_utc", "parent_date_modified_utc"):
                found[name] = parent.get(name)

    # Track unknown token types
    track_and_warn_unknown_values(
        TOKEN_TYPES, found_token_types, "TOKEN_TYPE",
        source_file, "autofill_profile_tokens", warning_collector,
        table_name=token_table,
    )

    return records


def parse_all_token_tables(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse all token-based address tables for a browser.

    Iterates over ADDRESS_TOKEN_TABLES and parses each applicable one.

    Returns:
        Combined list of token records from all tables
    """
    all_records = []

    for parent_table, token_table, browser_filter in ADDRESS_TOKEN_TABLES:
        # Skip if table is for a different browser
        if browser_filter and browser != browser_filter:
            continue

        records = parse_token_table(
            conn, parent_table, token_table,
            browser, file_entry, run_id, discovered_by,
            warning_collector=warning_collector,
            unread=unread,
        )
        all_records.extend(records)

    return all_records


# =============================================================================
# Login Data Parser
# =============================================================================

def parse_logins_table(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse Chromium logins table (saved credentials); every version has it.

    Also loads related security metadata from insecure_credentials,
    breached, and password_notes tables.
    """
    provenance = _provenance(browser, file_entry, run_id, discovered_by)
    texts = ("action_url", "username_element", "username_value", "password_element", "signon_realm")

    # Load security metadata from related tables
    insecure_urls = _load_insecure_credentials(conn)
    breached_urls = _load_breached_credentials(conn)
    password_notes = _load_password_notes(conn)

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        origin_url = row["origin_url"]
        if origin_url is None:
            raise TypeError("origin_url is NULL")
        found = {**provenance, "origin_url": origin_url, **{col: row.get(col) for col in texts}}

        # Encrypted password
        if row.get("password_value"):
            found["password_value_encrypted"] = row["password_value"]

        found.update(_webkit_times(row, "date_created", "date_last_used", "date_password_modified"))
        found.update((col, row[col]) for col in ("times_used", "blacklisted_by_user") if col in row)

        # Security metadata
        signon_realm = row.get("signon_realm")
        found["is_insecure"] = 1 if signon_realm in insecure_urls or origin_url in insecure_urls else 0
        found["is_breached"] = 1 if signon_realm in breached_urls or origin_url in breached_urls else 0
        if signon_realm in password_notes:
            found["password_notes"] = password_notes[signon_realm]
        elif origin_url in password_notes:
            found["password_notes"] = password_notes[origin_url]
        return found

    part = "logins"
    return read_all(_table_rows(
        conn, "logins", record, part=part, unread=unread,
        known_columns=KNOWN_LOGINS_COLUMNS, artifact_type="credentials",
        source_file=file_entry.get("logical_path", ""), warning_collector=warning_collector,
        needed=("origin_url",),
        texts=("origin_url",), side_texts=texts,
        side_numbers=(
            "date_created", "date_last_used", "date_password_modified", "times_used", "blacklisted_by_user",
        ),
        blobs=("password_value",),
    ), part, unread)


def _load_insecure_credentials(conn: sqlite3.Connection) -> Set[str]:
    """Load URLs flagged as insecure from insecure_credentials table."""
    try:
        if not has_table(conn, "insecure_credentials"):
            return set()

        cursor = conn.cursor()
        cursor.execute("SELECT signon_realm FROM insecure_credentials")
        return {row[0] for row in cursor.fetchall() if row[0]}
    except Exception as e:
        LOGGER.debug("Could not load insecure_credentials: %s", e)
        return set()


def _load_breached_credentials(conn: sqlite3.Connection) -> Set[str]:
    """Load URLs from breached table (known in data breaches)."""
    try:
        if not has_table(conn, "breached"):
            return set()

        cursor = conn.cursor()
        cursor.execute("SELECT signon_realm FROM breached")
        return {row[0] for row in cursor.fetchall() if row[0]}
    except Exception as e:
        LOGGER.debug("Could not load breached: %s", e)
        return set()


def _load_password_notes(conn: sqlite3.Connection) -> Dict[str, str]:
    """Load password notes from password_notes table."""
    try:
        if not has_table(conn, "password_notes"):
            return {}

        cursor = conn.cursor()
        cursor.execute("SELECT signon_realm, value FROM password_notes")
        return {row[0]: row[1] for row in cursor.fetchall() if row[0] and row[1]}
    except Exception as e:
        LOGGER.debug("Could not load password_notes: %s", e)
        return {}


# =============================================================================
# Edge-Specific Parsers
# =============================================================================

def parse_edge_autofill_field_values(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse Edge-specific autofill_edge_field_values table; not every version
    has it.

    Edge uses this table instead of/alongside the standard autofill table.
    The name of a field comes from autofill_edge_field_client_info; without
    it the field has its field_id as name.
    """
    source_file = file_entry.get("logical_path", "")
    provenance = _provenance(browser, file_entry, run_id, discovered_by)

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        field_id = row["field_id"] or None
        found = {
            **provenance,
            "name": field_id or "unknown",
            "value": row["value"],
            "field_id_hash": field_id,
        }
        # Edge uses Unix timestamps (seconds), NOT WebKit timestamps
        for column in ("date_created", "date_last_used"):
            if row.get(column):
                dt = unix_to_datetime(row[column])
                found[f"{column}_utc"] = dt.isoformat() if dt else None
        if row.get("count") is not None:
            found["count"] = row["count"]
        return found

    part = "autofill entries of Edge"
    options: Dict[str, Any] = {
        "unread": unread, "artifact_type": "autofill",
        "source_file": source_file, "warning_collector": warning_collector,
    }
    records = read_all(_optional_table_rows(
        conn, "autofill_edge_field_values", record, part=part,
        known_columns=KNOWN_EDGE_AUTOFILL_FIELD_VALUES_COLUMNS, needed=("field_id", "value"),
        side_texts=("field_id", "value"), side_numbers=("date_created", "date_last_used", "count"),
        **options,
    ), part, unread)
    part = "field names of Edge"
    names: Dict[str, Tuple[Optional[str], Optional[str]]] = dict(read_all(_optional_table_rows(
        conn, "autofill_edge_field_client_info",
        lambda row: (row["field_id"], (row["label"] or None, row["domain_value"] or None)), part=part,
        known_columns=KNOWN_EDGE_FIELD_CLIENT_INFO_COLUMNS, needed=("field_id", "label", "domain_value"),
        texts=("field_id",), side_texts=("label", "domain_value"),
        **options,
    ), part, unread))

    for found in records:
        field_id = found["field_id_hash"]
        label, domain = names.get(field_id, (None, None)) if field_id else (None, None)
        # Build notes with source info and domain context
        notes_parts = ["source:autofill_edge_field_values"]
        if domain:
            notes_parts.append(f"domain:{domain}")
        if label:
            found["name"] = label
            notes_parts.append(f"field_id_hash:{field_id}")
        found["notes"] = "; ".join(notes_parts)

    return records


def parse_edge_autofill_block_list(
    conn: sqlite3.Connection,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse Edge-specific autofill_edge_block_list table; not every version has
    it.

    This table contains sites/domains where the user has disabled autofill.
    """
    source_file = file_entry.get("logical_path", "")
    provenance = _provenance(browser, file_entry, run_id, discovered_by)
    texts = ("guid", "block_value", "meta_data", "device_model")
    found_block_value_types: Set[int] = set()
    found_attribute_flags: Set[int] = set()
    part = "block list of Edge"

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        block_value_type = row["block_value_type"]
        attribute_flag = row["attribute_flag"]

        # Track enum values for unknown detection
        if block_value_type is not None:
            found_block_value_types.add(block_value_type)
        if attribute_flag is not None:
            found_attribute_flags.add(attribute_flag)

        # Parse date_created - Edge uses Unix timestamp string or integer
        date_created = row["date_created"]
        date_created_utc = None
        if isinstance(date_created, str) and date_created:
            if date_created.isascii() and date_created.isdigit() and len(date_created) <= 20:
                date_created = int(date_created)
            else:
                error = ValueError("date_created is a text and not a time")
                if unread is None:
                    raise error
                unread.rows(part, "value(s) of kept row(s)").add(error)
        if date_created and isinstance(date_created, (int, float)):
            dt = unix_to_datetime(date_created)
            date_created_utc = dt.isoformat() if dt else None

        # Parse date_modified - integer timestamp
        date_modified = row["date_modified"]
        date_modified_utc = None
        if date_modified and date_modified > 0:
            dt = unix_to_datetime(date_modified)
            date_modified_utc = dt.isoformat() if dt else None

        return {
            **provenance,
            **{col: row[col] for col in texts},
            "block_value_type": block_value_type,
            "block_value_type_name": get_block_value_type_name(block_value_type) if block_value_type is not None else None,
            "attribute_flag": attribute_flag,
            "attribute_flag_name": get_attribute_flag_name(attribute_flag) if attribute_flag is not None else None,
            "date_created_utc": date_created_utc,
            "date_modified_utc": date_modified_utc,
            "notes": "source:autofill_edge_block_list",
        }

    numbers = ("block_value_type", "attribute_flag", "date_modified")
    records = read_all(_optional_table_rows(
        conn, "autofill_edge_block_list", record, part=part, unread=unread,
        known_columns=KNOWN_EDGE_AUTOFILL_BLOCK_LIST_COLUMNS, artifact_type="autofill_block_list",
        source_file=source_file, warning_collector=warning_collector,
        needed=(*texts, *numbers, "date_created"),
        side_texts=texts, side_numbers=numbers, side_values=("date_created",),
    ), part, unread)

    # Track unknown enum values
    track_and_warn_unknown_values(
        EDGE_BLOCK_VALUE_TYPES, found_block_value_types, "block_value_type",
        source_file, "autofill_block_list", warning_collector,
        table_name="autofill_edge_block_list",
    )
    track_and_warn_unknown_values(
        EDGE_ATTRIBUTE_FLAGS, found_attribute_flags, "attribute_flag",
        source_file, "autofill_block_list", warning_collector,
        table_name="autofill_edge_block_list",
    )

    return records
