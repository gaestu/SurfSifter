"""
Firefox Autofill Parser Modules.

One parser per file:

- ``parse_formhistory``: formhistory.sqlite, the form history and the deleted
  form history
- ``parse_logins_json``: logins.json (Firefox 32+)
- ``parse_signons``: signons.sqlite (Firefox < 32)

What cannot be read is added to an optional ``UnreadParts`` (#233); without
one a parser raises ``PartNotRead``. An optional ExtractionWarningCollector
gets the unknown tables, columns and JSON keys.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple, TYPE_CHECKING

from extractors._shared.extraction_warnings import warn_unknown_schema
from extractors._shared.timestamps import prtime_to_datetime, unix_milliseconds_to_iso
from extractors._shared.unread_json import JsonEntry, list_at, load_json_object, read_entries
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
    value_not_read,
)

from ._schemas import (
    KNOWN_MOZ_FORMHISTORY_COLUMNS,
    KNOWN_MOZ_DELETED_FORMHISTORY_COLUMNS,
    KNOWN_MOZ_SOURCES_COLUMNS,
    KNOWN_MOZ_HISTORY_TO_SOURCES_COLUMNS,
    KNOWN_LOGINS_JSON_ROOT_KEYS,
    KNOWN_LOGINS_JSON_ENTRY_KEYS,
    KNOWN_MOZ_LOGINS_COLUMNS,
    KNOWN_FORMHISTORY_TABLES,
    KNOWN_SIGNONS_TABLES,
    FORMHISTORY_TABLE_PATTERNS,
)

if TYPE_CHECKING:
    from extractors._shared.extraction_warnings import ExtractionWarningCollector


def _record(
    browser: str, file_entry: Dict[str, Any], file_path: Path, run_id: str, discovered_by: str
) -> Dict[str, Any]:
    """The values every record of a file has."""
    source_file = file_entry.get("logical_path", str(file_path))
    return {
        "browser": browser,
        "profile": file_entry.get("profile"),
        "run_id": run_id,
        "source_path": source_file,
        "discovered_by": discovered_by,
        "partition_index": file_entry.get("partition_index"),
        "fs_type": file_entry.get("fs_type"),
        "logical_path": source_file,
        "forensic_path": file_entry.get("forensic_path"),
    }


def _prtime_iso(value: Any) -> Optional[str]:
    time = prtime_to_datetime(value)
    return time.isoformat() if time else None


# =============================================================================
# formhistory.sqlite
# =============================================================================

# The parts of the file
_HISTORY = "form history"
_DELETED = "deleted form history"
_SOURCES = "sources of the deleted form history"


def parse_formhistory(
    db_path: Path,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Parse formhistory.sqlite.

    The form history and the deleted form history are read independently of
    each other. A deleted entry holds a GUID and a time only; its field and
    value are added when the form history still has the GUID.

    Args:
        db_path: The copy of the database
        browser: Browser key of ``FIREFOX_BROWSERS``
        file_entry: Manifest entry with profile, logical_path, etc.
        run_id: Current run ID
        discovered_by: Discovery attribution string
        warning_collector: Optional collector for schema warnings
        unread: Takes what of the file could not be read
        callbacks: Of the run; its log says when the copy was read with an
            open transaction rolled back

    Returns:
        The records for ``autofill`` and those for ``deleted_form_history``

    Raises:
        PartNotRead: The database could not be opened; without ``unread``
            also when anything else could not be read
    """
    common = _record(browser, file_entry, db_path, run_id, discovered_by)
    source_file = common["source_path"]
    with open_copy(db_path, callbacks) as conn:
        warn_unknown_schema(
            warning_collector, conn, source_file, "autofill",
            known_tables=KNOWN_FORMHISTORY_TABLES, patterns=FORMHISTORY_TABLE_PATTERNS,
            known_columns={"moz_formhistory": KNOWN_MOZ_FORMHISTORY_COLUMNS},
        )
        warn_unknown_schema(
            warning_collector, conn, source_file, "deleted_form_history",
            known_columns={
                "moz_deleted_formhistory": KNOWN_MOZ_DELETED_FORMHISTORY_COLUMNS,
                "moz_sources": KNOWN_MOZ_SOURCES_COLUMNS,
                "moz_history_to_sources": KNOWN_MOZ_HISTORY_TO_SOURCES_COLUMNS,
            },
        )
        entries = read_all(_history_rows(conn, common, unread), _HISTORY, unread)
        deleted = read_all(_deleted_rows(conn, common, unread), _DELETED, unread)
        if deleted:
            _add_origin_of_deleted(conn, deleted, entries, unread)
    return [record for _, _, record in entries], deleted


def _history_rows(
    conn: sqlite3.Connection, common: Dict[str, Any], unread: Optional[UnreadParts]
) -> Iterator[Tuple[Any, Optional[str], Dict[str, Any]]]:
    """Id, GUID and record of every entry of the form history."""
    def entry(row: Dict[str, Any]) -> Tuple[Any, Optional[str], Dict[str, Any]]:
        if row["fieldname"] is None:
            raise TypeError("fieldname is NULL")
        return row["id"], row["guid"], {
            **common,
            "name": row["fieldname"],
            "value": row["value"],
            "date_created_utc": _prtime_iso(row["firstused"]),
            "date_last_used_utc": _prtime_iso(row["lastused"]),
            "count": row["timesused"],
            "notes": f"guid:{row['guid']}" if row["guid"] else None,
        }

    require_tables(conn, "moz_formhistory")
    columns = table_columns(conn, "moz_formhistory")
    if columns.isdisjoint(("fieldname", "name")):
        raise PartNotRead("the table moz_formhistory has no column fieldname and no column name")
    # The times, the count and the GUID came with later versions
    others = column_list(
        columns, ("fieldname", "timesUsed", "firstUsed", "lastUsed", "guid"), older={"fieldname": ("name",)}
    )
    yield from read_rows(
        conn, f"SELECT id, value, {others} FROM moz_formhistory", "moz_formhistory", entry,
        texts=("fieldname",), side_texts=("value", "guid"),
        side_numbers=("timesused", "firstused", "lastused"),
        limit=TextLimit.of(conn), unread=unread, part=_HISTORY,
    )


def _deleted_rows(
    conn: sqlite3.Connection, common: Dict[str, Any], unread: Optional[UnreadParts]
) -> Iterator[Dict[str, Any]]:
    """The records of the deleted entries. The table came with version 4 of
    the database."""
    if not has_table(conn, "moz_deleted_formhistory"):
        return
    yield from read_rows(
        conn, "SELECT guid, timeDeleted FROM moz_deleted_formhistory", "moz_deleted_formhistory",
        lambda row: {
            **common,
            "guid": row["guid"],
            "time_deleted_utc": _prtime_iso(row["timedeleted"]),
        },
        side_texts=("guid",), side_numbers=("timedeleted",), unread=unread, part=_DELETED,
    )


def _add_origin_of_deleted(
    conn: sqlite3.Connection,
    deleted: List[Dict[str, Any]],
    entries: List[Tuple[Any, Optional[str], Dict[str, Any]]],
    unread: Optional[UnreadParts],
) -> None:
    """Add field, value and sources to the deleted entries whose GUID the
    form history still has."""
    history = {guid: (row_id, record) for row_id, guid, record in entries if guid}
    found = [(record, *history[record["guid"]]) for record in deleted if record["guid"] in history]
    sources = _sources_by_entry(conn, unread) if found else {}
    limit = TextLimit.of(conn)
    for record, row_id, original in found:
        # Many deleted entries can have the GUID of one entry
        try:
            limit.take(original["name"])
            limit.take(original["value"])
        except ValueError as error:
            value_not_read(error, _DELETED, unread)
            continue
        record["original_fieldname"] = original["name"]
        record["original_value"] = original["value"]
        record["notes"] = "correlated:moz_formhistory"
        if id_key(row_id) in sources:
            try:
                record["notes"] += f" | sources:{limit.join('; ', sources[id_key(row_id)])}"
            except ValueError as error:
                value_not_read(error, _DELETED, unread)


# Sources of an entry that its notes name
_MAX_SOURCES = 5


def _sources_by_entry(conn: sqlite3.Connection, unread: Optional[UnreadParts]) -> Dict[str, List[str]]:
    """Id of an entry -> its sources, for example the name of a search
    engine. The tables came with version 5 of the database. They are read one
    after the other: joined, a small file can be made to give any number of
    rows."""
    def rows(query: str, table: str, **columns: Any) -> Iterator[Dict[str, Any]]:
        if not has_table(conn, "moz_sources") and not has_table(conn, "moz_history_to_sources"):
            return
        yield from read_rows(
            conn, query, table, lambda row: row,
            limit=TextLimit.of(conn), unread=unread, part=_SOURCES, **columns,
        )

    names = {
        id_key(row["id"]): row["source"]
        for row in read_all(
            rows("SELECT id, source FROM moz_sources", "moz_sources", side_texts=("source",)), _SOURCES, unread
        )
    }
    sources: Dict[str, List[str]] = {}
    links = rows("SELECT history_id, source_id FROM moz_history_to_sources", "moz_history_to_sources")
    for row in read_all(links, _SOURCES, unread):
        found = sources.setdefault(id_key(row["history_id"]), [])
        if len(found) < _MAX_SOURCES:
            found.append(names.get(id_key(row["source_id"])) or f"source_id={row['source_id']}")
    return sources


# =============================================================================
# Saved logins
# =============================================================================

_LOGINS = "logins"


def _login_record(common: Dict[str, Any], login: Dict[str, Any], notes: List[str]) -> Dict[str, Any]:
    """
    The record of a saved login.

    Args:
        common: ``_record``
        login: Name of Firefox -> value; the names are the same in
            logins.json and in signons.sqlite
        notes: What the notes begin with

    User name and password are encrypted; they are kept as they are.
    """
    username, password = login["encryptedUsername"], login["encryptedPassword"]
    if login["guid"]:
        notes.append(f"guid:{login['guid']}")
    if login["encType"] is not None:
        notes.append(f"encType:{login['encType']}")
    if username:
        notes.append(f"encryptedUsername:{username[:50]}..." if len(username) > 50 else f"encryptedUsername:{username}")
    return {
        **common,
        "origin_url": login["hostname"] or "",
        "action_url": login["formSubmitURL"],
        "signon_realm": login["httpRealm"],
        "username_element": login["usernameField"] or None,
        "password_element": login["passwordField"] or None,
        # Base64; characters UTF-8 cannot encode are written as escapes
        "password_value_encrypted": password.encode("utf-8", "backslashreplace") if password else None,
        # Milliseconds, unlike most times of Firefox
        "date_created_utc": unix_milliseconds_to_iso(login["timeCreated"]),
        "date_last_used_utc": unix_milliseconds_to_iso(login["timeLastUsed"]),
        "date_password_modified_utc": unix_milliseconds_to_iso(login["timePasswordChanged"]),
        "times_used": login["timesUsed"],
        "notes": notes,
    }


_LOGIN_TEXTS = (
    "hostname", "httpRealm", "formSubmitURL", "usernameField", "passwordField",
    "encryptedUsername", "encryptedPassword", "guid",
)
_LOGIN_NUMBERS = ("encType", "timeCreated", "timeLastUsed", "timePasswordChanged", "timesUsed")


def parse_logins_json(
    json_path: Path,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
) -> List[Dict[str, Any]]:
    """
    Parse logins.json.

    A login that was deleted and may still be on the server of Firefox Sync
    stays in the file with its GUID and the time of its last password only;
    its record says ``deleted:true`` in the notes.

    Args:
        json_path: The copy of the file
        browser, file_entry, run_id, discovered_by, warning_collector,
            unread: As in ``parse_formhistory``

    Returns:
        The records for ``credentials``. The texts can hold characters
        SQLite cannot store (``bindable_record``).

    Raises:
        ValueError, PartNotRead: The file is no JSON, or holds no list of
            logins; Firefox writes the list also when it is empty
    """
    common = _record(browser, file_entry, json_path, run_id, discovered_by)
    source_file = common["source_path"]

    # Bytes that are not UTF-8 become escapes in the case
    data = load_json_object(json_path, errors="surrogateescape")
    if data.get("logins") is None:
        raise PartNotRead("the file has no logins")
    logins = list_at(data, "logins")

    seen_keys: Set[str] = set()

    def record(_: int, entry: JsonEntry) -> Dict[str, Any]:
        seen_keys.update(entry.keys())
        deleted = entry.flag("deleted")
        if entry.data.get("hostname") is None and not deleted:
            entry.errors.append(ValueError("the login has no hostname"))
        login = {name: entry.text(name) for name in _LOGIN_TEXTS}
        login.update({name: entry.number(name) for name in _LOGIN_NUMBERS})
        found = _login_record(common, login, ["deleted:true"] if deleted else [])
        # Sync metadata (Firefox 57+)
        found["notes"] += [
            f"{name}:{value}"
            for name, value in (
                ("syncCounter", entry.number("syncCounter")), ("everSynced", entry.flag("everSynced")),
            )
            if value is not None
        ]
        return {
            **found,
            "username_value": entry.text("username"),
            "times_used": found["times_used"] or None,
            "notes": "; ".join(found["notes"]) or None,
        }

    records = read_entries(enumerate(logins), record, part=_LOGINS, unread=unread)

    if warning_collector:
        for key in sorted(data.keys() - KNOWN_LOGINS_JSON_ROOT_KEYS):
            warning_collector.add_json_unknown_key(
                key_path=key,
                source_file=source_file,
                artifact_type="credentials",
                sample_value=type(data[key]).__name__,
            )
        for key in sorted(seen_keys - KNOWN_LOGINS_JSON_ENTRY_KEYS):
            warning_collector.add_json_unknown_key(
                key_path=f"logins[].{key}",
                source_file=source_file,
                artifact_type="credentials",
            )
    return records


def parse_signons(
    db_path: Path,
    browser: str,
    file_entry: Dict[str, Any],
    run_id: str,
    discovered_by: str,
    *,
    warning_collector: Optional["ExtractionWarningCollector"] = None,
    unread: Optional[UnreadParts] = None,
    callbacks: Any = None,
) -> List[Dict[str, Any]]:
    """
    Parse signons.sqlite, which Firefox used before version 32 (2014) and
    then moved to logins.json.

    Args:
        db_path: The copy of the database
        browser, file_entry, run_id, discovered_by, warning_collector,
            unread, callbacks: As in ``parse_formhistory``

    Returns:
        The records for ``credentials``
    """
    common = _record(browser, file_entry, db_path, run_id, discovered_by)

    def record(row: Dict[str, Any]) -> Dict[str, Any]:
        login = {name: row[name.lower()] for name in (*_LOGIN_TEXTS, *_LOGIN_NUMBERS)}
        found = _login_record(common, login, ["source:signons.sqlite (legacy)"])
        return {**found, "notes": "; ".join(found["notes"])}

    def rows() -> Iterator[Dict[str, Any]]:
        with open_copy(db_path, callbacks) as conn:
            require_tables(conn, "moz_logins")
            warn_unknown_schema(
                warning_collector, conn, common["source_path"], "credentials",
                known_tables=KNOWN_SIGNONS_TABLES, patterns=["moz_", "login", "password"],
                known_columns={"moz_logins": KNOWN_MOZ_LOGINS_COLUMNS},
            )
            # guid, encType, the times and the count came with later versions
            later = ("guid", *_LOGIN_NUMBERS)
            first = [name for name in _LOGIN_TEXTS if name not in later]
            yield from read_rows(
                conn,
                f"SELECT {', '.join(first)}, {column_list(table_columns(conn, 'moz_logins'), later)} FROM moz_logins",
                "moz_logins",
                record,
                side_texts=[name.lower() for name in _LOGIN_TEXTS],
                side_numbers=[name.lower() for name in _LOGIN_NUMBERS],
                limit=TextLimit.of(conn), unread=unread, part=_LOGINS,
            )

    return read_all(rows(), _LOGINS, unread)
