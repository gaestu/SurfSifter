"""
The rows of one extractor in the evidence tables (issue #155).

The latest ingestion of an extractor replaces its earlier rows, whatever
run wrote them, and never touches a row of another extractor. This module
knows how the rows of one extractor are told apart in a table, deletes
them, counts and marks the rows an ingestion wrote, carries the tags of
replaced rows over to the equal new rows, and removes pictures no extractor
finds any more.

How the owner of a row is told, per table:

- a ``discovered_by`` column: the value is the extractor's name, or starts
  with ``<name>:`` (see ``discovered_by_condition``);
- an ``extractor_name`` column: the value is the extractor's name;
- a table in ``SINGLE_WRITER_TABLES``: one extractor writes it, so every
  row of the evidence is that extractor's.

A table with none of the three cannot be replaced by an extractor.

Everything here runs inside the transaction of the ingestion and never
commits.
"""
from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from core.logging import get_logger

from .generic import discovered_by_condition

__all__ = [
    "DISCOVERED_BY_ADDED_TABLES",
    "NEVER_REPLACED_TABLES",
    "SHARED_TABLE_WRITERS",
    "SINGLE_WRITER_TABLES",
    "TAG_ARTIFACT_TABLES",
    "CarriedTags",
    "ExtractorRows",
    "LostTag",
    "RemovedMatches",
    "remove_images_without_discovery",
]

LOGGER = get_logger("core.database.helpers.ingestion_rows")

# Tables with one writer: every row of the evidence belongs to that extractor
SINGLE_WRITER_TABLES: Dict[str, str] = {
    "firefox_cache_index": "cache_firefox",
    "firefox_profiles": "firefox_profiles",
    "firefox_installs": "firefox_profiles",
    "firefox_containers": "firefox_profiles",
    "tor_state": "tor_state",
    "session_storage": "chromium_browser_storage",
    "windows_users": "system_dpapi_decrypt",
    "dpapi_master_keys": "system_dpapi_decrypt",
    "chromium_app_keys": "system_dpapi_decrypt",
    "decrypt_audit": "system_dpapi_decrypt",
}

# Tables no ingestion replaces, whatever an extractor declares: the records
# of what ran (never rewritten), the pictures (one row per picture, shared
# between extractors; removed only when no find is left) and what the
# investigator made.
#
# ``extracted_files`` is not in the list: an extraction writes the list of
# the files it copied, and that list is kept per run (no extractor declares
# the table for it). The two extractors that write the list during their
# ingestion (bulk_extractor, swiftbeaver: the files they carved) declare it,
# or the list would grow by one set at every ingestion.
NEVER_REPLACED_TABLES = frozenset({
    "process_log",
    "extractor_statistics",
    "images",
    "tags",
    "tag_associations",
})

# Tables shared by several extractors that got ``discovered_by`` with
# migration 0016 (which fills it for the rows of earlier versions). Their
# inserts do not pass it: ``set_discovered_by`` names the extractor.
DISCOVERED_BY_ADDED_TABLES: Tuple[str, ...] = (
    "browser_cache_inventory",
    "browser_config",
    "browser_extensions",
    "favicons",
    "favicon_mappings",
    "top_sites",
    "indexeddb_databases",
    "indexeddb_entries",
    "local_storage",
    "storage_identifiers",
    "storage_tokens",
    "sync_data",
    "synced_devices",
    "os_indicators",
)

# The extractors that write each of these tables (their registered names).
# Used once, when migration 0016 attributes the rows written before it: a
# row is given to the one extractor its run id is recorded for only if that
# extractor writes the table at all. ``browser_cache_inventory`` is written
# by nearly every browser extractor and is not limited.
# tests/extractors/test_ingestion_frame_declarations.py keeps the lists equal
# to what the extractors declare.
SHARED_TABLE_WRITERS: Dict[str, Tuple[str, ...]] = {
    "browser_config": ("chromium_config", "firefox_config", "tor_state"),
    "browser_extensions": ("chromium_extensions", "firefox_extensions", "safari_extensions"),
    "favicons": ("chromium_favicons", "firefox_favicons", "safari_favicons"),
    "favicon_mappings": ("chromium_favicons", "firefox_favicons", "safari_favicons"),
    "top_sites": ("chromium_favicons", "safari_top_sites"),
    "indexeddb_databases": ("chromium_browser_storage", "firefox_browser_storage", "safari_storage"),
    "indexeddb_entries": ("chromium_browser_storage", "firefox_browser_storage", "safari_storage"),
    "local_storage": (
        "chromium_browser_storage", "edge_legacy_container", "firefox_browser_storage",
        "ie_dom_storage", "safari_storage",
    ),
    "storage_identifiers": ("firefox_browser_storage", "safari_storage"),
    "storage_tokens": ("firefox_browser_storage", "safari_storage"),
    "sync_data": ("chromium_sync_data", "firefox_sync_data"),
    "synced_devices": ("chromium_sync_data", "firefox_sync_data"),
    "os_indicators": ("system_macos_plist", "system_registry"),
}

# ``tag_associations.artifact_type`` -> the table its ``artifact_id`` is a
# row id of. Only tables an extractor writes; a tag on a row of another
# table (``downloads``, ``timeline``, ``stored_sites``) is not affected by
# an ingestion. ``images`` is handled by the removal of pictures.
TAG_ARTIFACT_TABLES: Dict[str, str] = {
    "url": "urls",
    "cache_entry": "urls",
    "cookie": "cookies",
    "cookies": "cookies",
    "bookmark": "bookmarks",
    "bookmarks": "bookmarks",
    "browser_download": "browser_downloads",
    "browser_downloads": "browser_downloads",
    "browser_history": "browser_history",
    "history": "browser_history",
    "browser_search_term": "browser_search_terms",
    "browser_extension": "browser_extensions",
    "autofill": "autofill",
    "autofill_block_list": "autofill_block_list",
    "autofill_iban": "autofill_ibans",
    "autofill_profile_token": "autofill_profile_tokens",
    "credential": "credentials",
    "credit_card": "credit_cards",
    "deleted_form_history": "deleted_form_history",
    "search_engine": "search_engines",
    "closed_tab": "closed_tabs",
    "session_tab": "session_tabs",
    "session_form_data": "session_form_data",
    "site_engagement": "site_engagement",
    "site_permission": "site_permissions",
    "media_playback": "media_playback",
    "local_storage": "local_storage",
    "session_storage": "session_storage",
    "indexeddb_entry": "indexeddb_entries",
    "storage_identifier": "storage_identifiers",
    "auth_token": "storage_tokens",
    "jump_list": "jump_list_entries",
    "jump_list_entry": "jump_list_entries",
    "installed_software": "os_indicators",
    "app_execution": "os_indicators",
    "user_activity": "os_indicators",
}

# Columns that are not part of what a row says: two rows that differ only
# in these are the same artifact. The id, columns that point at the id of
# another row, and columns SQLite fills with the time of the insert are
# found in the schema (see _compared_columns).
_NEVER_COMPARED = frozenset({"run_id", "discovered_by", "extractor_version"})
_NOT_COMPARED_BY_TABLE: Dict[str, frozenset] = {
    # set in code to the time of the ingestion
    "browser_cache_inventory": frozenset({"ingestion_timestamp_utc"}),
    # written later by DPAPI Decrypt, not by the extractor of the row
    "cookies": frozenset({"decrypted_value", "decrypt_status"}),
    "credentials": frozenset({"password_value_decrypted", "decrypt_status"}),
    "credit_cards": frozenset({"card_number_decrypted", "decrypt_status"}),
    # context of the same visit from Chromium's context_annotations, added by
    # #9: a visit ingested before has them empty, and its tag must reach the
    # new row of the visit
    "browser_history": frozenset({"foreground_duration_ms", "page_end_reason", "page_end_reason_name"}),
}
# Columns added later, by table: a row ingested before has them empty, and its
# tag must reach the new row, which has a value. Two rows that both have a
# value are compared by it. Here the Firefox container (#4): the same page can
# be open in two containers; and the partition, which Chromium Downloads and
# Firefox History did not store before #259.
_EMPTY_BEFORE_BY_TABLE: Dict[str, Tuple[str, ...]] = {
    "browser_downloads": ("partition_index",),
    "browser_history": ("partition_index",),
    "session_tabs": ("user_context_id",),
    "closed_tabs": ("user_context_id",),
    "local_storage": ("user_context_id",),
    "indexeddb_databases": ("user_context_id",),
}

# Columns that hold the row id of another row, where the schema does not say
# so with a foreign key: column -> the table of that row. The id changes
# when the other row is replaced, so the id is not compared; the row it
# points at is (see ExtractorRows._signature). ``session_tabs.window_id``
# is not here: it holds the window number of the browser, a plain value.
_REFERENCES_BY_TABLE: Dict[str, Dict[str, str]] = {
    "session_tab_history": {"tab_id": "session_tabs"},
    "session_form_data": {"tab_id": "session_tabs"},
}

# A row another row points at that is not there
_NO_ROW = ("<no row>",)

_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]*$")

# Row ids per statement (SQLite's limit of variables is far above it)
_ID_BATCH = 500

# Values of a lost tag's row shown in the log, in this order of preference
# (no "value": the value of a cookie or of a storage entry does not belong
# in a log)
_DESCRIBING_COLUMNS = (
    "url", "file_path", "origin", "domain", "host", "name", "title", "term",
    "key", "target_path", "filename",
)

# Longest value in such a text
_DESCRIBED_LENGTH = 120


def _quote(identifier: str) -> str:
    """An identifier of the schema for use in SQL; refuses anything else."""
    if not _IDENTIFIER.match(identifier):
        raise ValueError(f"not a table or column name: {identifier!r}")
    return f'"{identifier}"'


def _table_info(conn: sqlite3.Connection, table: str) -> List[tuple]:
    return [tuple(row) for row in conn.execute(f"PRAGMA table_info({_quote(table)})")]


def _references(conn: sqlite3.Connection, table: str) -> Dict[str, str]:
    """Columns of ``table`` that hold the row id of another row: column -> its table."""
    found = {
        tuple(row)[3]: tuple(row)[2]
        for row in conn.execute(f"PRAGMA foreign_key_list({_quote(table)})")
    }
    found.update(_REFERENCES_BY_TABLE.get(table, {}))
    return found


def _compared_columns(
    conn: sqlite3.Connection, table: str, also_left_out: Iterable[str] = ()
) -> List[str]:
    """The columns that say what a row of ``table`` is.

    Left out: the id, the columns of ``_NEVER_COMPARED`` and
    ``_NOT_COMPARED_BY_TABLE``, ``also_left_out`` (what an extractor fills
    with the time of the ingestion), columns SQLite fills with the time of
    the insert, and the columns that hold the id of another row. The columns
    of ``_EMPTY_BEFORE_BY_TABLE`` are compared apart, see ``_equal_new_rows``.
    """
    left_out = (
        _NEVER_COMPARED | set(_references(conn, table)) | set(also_left_out)
        | _NOT_COMPARED_BY_TABLE.get(table, frozenset()) | set(_EMPTY_BEFORE_BY_TABLE.get(table, ()))
    )
    names = []
    for _cid, name, _type, _notnull, default, pk in _table_info(conn, table):
        if pk or name in left_out:
            continue
        # Filled with the time of the insert by SQLite
        if default is not None and ("CURRENT_" in str(default).upper() or "now" in str(default).lower()):
            continue
        names.append(name)
    return names


@dataclass(frozen=True)
class LostTag:
    """A tag that could not be carried over: its row has no equal new row."""

    tag: str
    artifact_type: str
    table: str
    row: str  # what the row was, for the log


@dataclass(frozen=True)
class RemovedMatches:
    """The matches against hash lists that went with a removed picture."""

    row: str  # which picture it was, for the log
    lists: str  # the lists it matched
    count: int


@dataclass
class CarriedTags:
    """What happened to the tags on the replaced rows of an ingestion."""

    carried: int = 0
    lost: List[LostTag] = field(default_factory=list)


@dataclass
class _TaggedRow:
    old_id: int
    signature: Tuple[Any, ...]
    description: str
    # The values of the columns of _EMPTY_BEFORE_BY_TABLE
    later: Tuple[Any, ...] = ()
    # The values of the columns the extractor leaves out (``not_compared``)
    left_out: Tuple[Any, ...] = ()
    kinds: List[str] = field(default_factory=list)
    # Its place among the old rows that say the same, and their number; 0 if
    # the place does not count (see ExtractorRows._note_places)
    place: int = 0
    equal_rows: int = 0


class ExtractorRows:
    """
    The rows of one extractor in the tables it writes, during one ingestion.

    The calls come in this order, all in the ingestion's transaction::

        rows = ExtractorRows(conn, evidence_id, name, tables, names)
        rows.mark()                 # before anything is changed
        rows.note_tagged_rows()
        rows.note_found_images()
        rows.delete_earlier()
        ...                         # the extractor writes its rows
        rows.set_discovered_by()
        rows.count_written()
        rows.carry_tags()           # only when the ingestion is kept
        rows.remove_images_no_longer_found()

    Args:
        conn: Connection of the evidence database
        evidence_id: Evidence ID
        extractor_name: Registered name of the extractor
        tables: The tables the extractor writes rows into
        discovered_by_names: The names the extractor writes into
            ``discovered_by`` (default: its registered name)
        not_compared: Columns, by table, that the extractor fills with the
            time of the ingestion, or that an earlier version filled with a
            wrong value; they are left out when a tag looks for the equal
            new row, unless a new row is equal in them too

    Raises:
        ValueError: A table does not exist, is one that is never replaced
            (``NEVER_REPLACED_TABLES``), has no ``id`` or ``evidence_id``
            column, does not number its rows with AUTOINCREMENT, has no way
            to tell the extractor's rows, or is a single-writer table of
            another extractor
    """

    def __init__(
        self,
        conn: sqlite3.Connection,
        evidence_id: int,
        extractor_name: str,
        tables: Sequence[str],
        discovered_by_names: Optional[Sequence[str]] = None,
        not_compared: Optional[Mapping[str, Sequence[str]]] = None,
    ) -> None:
        self.conn = conn
        self.evidence_id = evidence_id
        self.extractor_name = extractor_name
        self.names = list(dict.fromkeys(discovered_by_names or [extractor_name]))
        self._not_compared = {table: tuple(columns) for table, columns in (not_compared or {}).items()}
        # (table, row id) -> what the row says, for rows other rows point at
        self._signatures: Dict[Tuple[str, int], Tuple[Any, ...]] = {}
        self._owner_kind: Dict[str, str] = {}
        self._columns: Dict[str, List[str]] = {}
        for table in dict.fromkeys(tables):
            columns = [info[1] for info in _table_info(conn, table)]
            if not columns:
                raise ValueError(f"{extractor_name}: no table {table!r} in the evidence database")
            if table in NEVER_REPLACED_TABLES:
                raise ValueError(
                    f"{extractor_name}: table {table!r} is never replaced by an ingestion"
                )
            if "id" not in columns or "evidence_id" not in columns:
                raise ValueError(f"{extractor_name}: table {table!r} has no id or no evidence_id column")
            # The rows an ingestion wrote are those with an id above the
            # mark. Without AUTOINCREMENT SQLite gives the ids of deleted
            # rows out again, and the new rows would not be found
            created = conn.execute(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", (table,)
            ).fetchone()
            if "AUTOINCREMENT" not in str(created[0] if created else "").upper():
                raise ValueError(
                    f"{extractor_name}: table {table!r} does not number its rows with AUTOINCREMENT"
                )
            self._columns[table] = columns
            self._owner_kind[table] = self._kind_of(table, columns)
        self.tables = self._children_first(list(self._columns))
        self._marks: Dict[str, int] = {}
        self._tagged: Dict[str, List[_TaggedRow]] = {}
        self._found_images: List[int] = []
        self.removed_matches: List[RemovedMatches] = []
        self.deleted: Dict[str, int] = {}

    # ------------------------------------------------------------ ownership
    def _kind_of(self, table: str, columns: List[str]) -> str:
        if "discovered_by" in columns:
            return "discovered_by"
        if "extractor_name" in columns:
            return "extractor_name"
        writer = SINGLE_WRITER_TABLES.get(table)
        if writer is None:
            raise ValueError(
                f"{self.extractor_name}: the rows of an extractor cannot be told apart in "
                f"table {table!r} (no discovered_by, no extractor_name, not a single-writer table)"
            )
        if writer != self.extractor_name:
            raise ValueError(
                f"{self.extractor_name}: table {table!r} is written by {writer} only"
            )
        return "single_writer"

    def _children_first(self, tables: List[str]) -> List[str]:
        """Tables that point at another declared table come before it."""
        parents: Dict[str, Set[str]] = {}
        for table in tables:
            parents[table] = {
                tuple(row)[2] for row in self.conn.execute(f"PRAGMA foreign_key_list({_quote(table)})")
            } & set(tables) - {table}
        ordered: List[str] = []
        remaining = list(tables)
        while remaining:
            # a table is ready when no remaining table points at it
            ready = [t for t in remaining if not any(t in parents[other] for other in remaining if other != t)]
            if not ready:  # a cycle: keep the declared order
                ready = remaining[:1]
            for table in ready:
                ordered.append(table)
                remaining.remove(table)
        return ordered

    def _owner_condition(self, table: str, alias: str = "") -> Tuple[str, List[Any]]:
        """SQL (starting with `` AND``) that limits ``table`` to the extractor's rows."""
        kind = self._owner_kind[table]
        prefix = f"{alias}." if alias else ""
        if kind == "discovered_by":
            sql, params = discovered_by_condition(self.names)
            if prefix:
                sql = sql.replace("discovered_by", f"{prefix}discovered_by")
            return sql, list(params)
        if kind == "extractor_name":
            return f" AND {prefix}extractor_name = ?", [self.extractor_name]
        return "", []

    # ------------------------------------------------------------ the frame
    def mark(self) -> None:
        """Remember the highest row id of every table, before the ingestion."""
        for table in self.tables:
            row = self.conn.execute(f"SELECT COALESCE(MAX(id), 0) FROM {_quote(table)}").fetchone()
            self._marks[table] = int(row[0])

    def _earlier_rows(self, table: str) -> Tuple[str, List[Any]]:
        """``WHERE`` condition of the rows ``delete_earlier`` deletes in ``table``.

        ``count_earlier`` counts with the same condition (issue #181).
        """
        condition, params = self._owner_condition(table)
        return f"evidence_id = ?{condition}", [self.evidence_id, *params]

    def count_earlier(self) -> Dict[str, int]:
        """Rows ``delete_earlier`` would delete now, per table (tables without one left out)."""
        counts: Dict[str, int] = {}
        for table in self.tables:
            where, params = self._earlier_rows(table)
            row = self.conn.execute(f"SELECT COUNT(*) FROM {_quote(table)} WHERE {where}", params).fetchone()
            if row[0]:
                counts[table] = int(row[0])
        return counts

    def delete_earlier(self) -> Dict[str, int]:
        """Delete the extractor's rows of the evidence, of every run.

        Returns:
            Rows deleted per table (tables without a deleted row left out)
        """
        for table in self.tables:
            where, params = self._earlier_rows(table)
            # rowcount excludes rows changed by triggers (e.g. URL search index, #62)
            cursor = self.conn.execute(f"DELETE FROM {_quote(table)} WHERE {where}", params)
            if cursor.rowcount > 0:
                self.deleted[table] = cursor.rowcount
        return dict(self.deleted)

    def set_discovered_by(self) -> None:
        """Name the extractor on the rows it wrote, where the insert left it open.

        In every table whose owner is told by ``discovered_by`` and that
        allows a row without one. A row is one the ingestion wrote when its
        id is above the mark; the transaction holds the write lock, so no
        other writer made such a row.
        """
        for table in self.tables:
            if self._owner_kind[table] != "discovered_by" or not _is_nullable(self.conn, table, "discovered_by"):
                continue
            self.conn.execute(
                f"UPDATE {_quote(table)} SET discovered_by = ? "
                "WHERE id > ? AND evidence_id = ? AND discovered_by IS NULL",
                (self.extractor_name, self._marks[table], self.evidence_id),
            )

    def count_written(self) -> Dict[str, int]:
        """Rows the ingestion wrote, per table (tables without a row left out)."""
        written: Dict[str, int] = {}
        for table in self.tables:
            row = self.conn.execute(
                f"SELECT COUNT(*) FROM {_quote(table)} WHERE id > ? AND evidence_id = ?",
                (self._marks[table], self.evidence_id),
            ).fetchone()
            if row[0]:
                written[table] = int(row[0])
        return written

    # ------------------------------------------------------------- pictures
    def note_found_images(self) -> int:
        """Read which pictures the extractor has found, before its finds are deleted."""
        if "image_discoveries" not in self._columns:
            return 0
        condition, params = self._owner_condition("image_discoveries")
        self._found_images = [
            int(row[0]) for row in self.conn.execute(
                f"SELECT DISTINCT image_id FROM image_discoveries WHERE evidence_id = ?{condition}",
                [self.evidence_id, *params],
            )
        ]
        return len(self._found_images)

    def remove_images_no_longer_found(self) -> Tuple[int, List[LostTag]]:
        """Remove the pictures the extractor had found and nobody finds any more.

        The matches against hash lists that went with them are in
        ``removed_matches`` afterwards.
        """
        self.removed_matches = []
        if not self._found_images:
            return 0, []
        return remove_images_without_discovery(
            self.conn, self.evidence_id, self._found_images, self.removed_matches
        )

    # ----------------------------------------------------------------- tags
    def _artifact_types(self, table: str) -> List[str]:
        return [kind for kind, name in TAG_ARTIFACT_TABLES.items() if name == table]

    def _compared(self, table: str) -> List[str]:
        return _compared_columns(self.conn, table, self._not_compared.get(table, ()))

    def _left_out(self, table: str) -> List[str]:
        """The columns of ``table`` that the extractor leaves out of the comparison."""
        return [column for column in self._not_compared.get(table, ()) if column in self._columns[table]]

    def _replaced_references(self, table: str) -> List[Tuple[str, str]]:
        """``(column, table)`` of the columns that point at a row this ingestion replaces."""
        return sorted(
            (column, parent) for column, parent in _references(self.conn, table).items()
            if parent in self._columns and column in self._columns.get(table, _table_columns(self.conn, table))
        )

    def _row_signature(self, table: str, row_id: Any) -> Tuple[Any, ...]:
        """What the row ``row_id`` of ``table`` says (for a row another row points at)."""
        if row_id is None:
            return (None,)
        key = (table, int(row_id))
        known = self._signatures.get(key)
        if known is not None:
            return known
        compared = self._compared(table)
        references = self._replaced_references(table)
        columns = [*compared, *(column for column, _parent in references)]
        row = self.conn.execute(
            f"SELECT {', '.join(_quote(column) for column in columns) or '1'} "
            f"FROM {_quote(table)} WHERE id = ?", (int(row_id),),
        ).fetchone() if columns else None
        if row is None:
            signature = _NO_ROW
        else:
            signature = self._signature(table, tuple(row), len(compared), references)
        self._signatures[key] = signature
        return signature

    def _signature(
        self, table: str, values: Tuple[Any, ...], own: int, references: List[Tuple[str, str]]
    ) -> Tuple[Any, ...]:
        """What a row says: its own values, and what the rows it points at say.

        ``values`` holds the ``own`` compared values first, then the value
        of each column of ``references``. The id of a replaced row differs
        between two ingestions; what that row says does not. So an entry of
        an IndexedDB database equals the same entry of the same database
        only, not the same entry of the database of another site.
        """
        signature = tuple(values[:own])
        for (_column, parent), value in zip(references, values[own:]):
            signature += (self._row_signature(parent, value),)
        return signature

    def note_tagged_rows(self) -> int:
        """Read the extractor's rows that carry a tag, before they are deleted.

        Returns:
            Number of tagged rows noted
        """
        noted = 0
        for table in self.tables:
            kinds = self._artifact_types(table)
            if not kinds:
                continue
            compared = self._compared(table)
            if not compared:
                continue
            references = self._replaced_references(table)
            condition, params = self._owner_condition(table, alias="t")
            later = _EMPTY_BEFORE_BY_TABLE.get(table, ())
            left_out = self._left_out(table)
            before = len(later) + len(left_out)
            select = ", ".join(
                f"t.{_quote(column)}"
                for column in [*later, *left_out, *compared, *(column for column, _p in references)]
            )
            by_id: Dict[int, _TaggedRow] = {}
            for kind in kinds:
                rows = self.conn.execute(
                    f"SELECT t.id, {select} FROM {_quote(table)} t "
                    f"WHERE t.evidence_id = ?{condition} AND t.id IN ("
                    "SELECT artifact_id FROM tag_associations "
                    "WHERE evidence_id = ? AND artifact_type = ?) ORDER BY t.id",
                    [self.evidence_id, *params, self.evidence_id, kind],
                ).fetchall()
                for row in rows:
                    old_id, values = int(row[0]), tuple(row[1 + before:])
                    tagged = by_id.get(old_id)
                    if tagged is None:
                        tagged = by_id[old_id] = _TaggedRow(
                            old_id=old_id,
                            signature=self._signature(table, values, len(compared), references),
                            description=_describe(compared, values[:len(compared)]),
                            later=tuple(row[1:1 + len(later)]),
                            left_out=tuple(row[1 + len(later):1 + before]),
                        )
                    tagged.kinds.append(kind)
            if by_id:
                self._tagged[table] = [by_id[old_id] for old_id in sorted(by_id)]
                self._note_places(table)
                noted += len(by_id)
        return noted

    def _note_places(self, table: str) -> None:
        """Note the place of each tagged row from before a column of
        ``_EMPTY_BEFORE_BY_TABLE``, and of each one of a table with columns the
        extractor leaves out, among the old rows that say the same. The new
        rows can differ in that column, so it matters which one gets the tag;
        the equal rows of a file are written in the same order again."""
        later = _EMPTY_BEFORE_BY_TABLE.get(table, ())
        empty = (None,) * len(later)
        if not later and not self._left_out(table):
            return
        tagged_rows = {row.signature: [] for row in self._tagged[table] if row.later == empty}
        if not tagged_rows:
            return
        for tagged in self._tagged[table]:
            if tagged.signature in tagged_rows:
                tagged_rows[tagged.signature].append(tagged)
        compared = self._compared(table)
        references = self._replaced_references(table)
        own = len(compared)
        own_values = {signature[:own] for signature in tagged_rows}
        select = ", ".join(
            f"t.{_quote(column)}" for column in [*compared, *(column for column, _p in references), *later]
        )
        condition, params = self._owner_condition(table, alias="t")
        candidates = [
            tuple(row) for row in self.conn.execute(
                f"SELECT t.id, {select} FROM {_quote(table)} t WHERE t.evidence_id = ?{condition} ORDER BY t.id",
                [self.evidence_id, *params],
            ) if tuple(row)[1:own + 1] in own_values
        ]
        equal: Dict[Tuple[Any, ...], List[int]] = {}
        numbered = set()
        for row in candidates:
            end = len(row) - len(later)
            signature = self._signature(table, row[1:end], own, references)
            if signature in tagged_rows:
                equal.setdefault(signature, []).append(int(row[0]))
                if row[end:] != empty:
                    numbered.add(signature)
        for signature, ids in equal.items():
            if signature in numbered:
                continue
            places = {old_id: place for place, old_id in enumerate(ids)}
            for tagged in tagged_rows[signature]:
                tagged.place, tagged.equal_rows = places[tagged.old_id], len(ids)

    def carry_tags(self) -> CarriedTags:
        """Move the tags of the replaced rows to the equal new rows.

        A new row equals an old one when every compared column holds the
        same value (NULL equals NULL) and the rows they point at say the
        same. When several old rows are equal to each other, the first takes
        the first equal new row, the second the second, in the order of
        their ids. A column of ``_EMPTY_BEFORE_BY_TABLE`` counts only where
        the old row has a value in it; without one the row takes the new row
        at its own place among the equal ones (``_note_places``), if there are
        as many as before. The columns the extractor leaves out do the same:
        a new row that is equal in them too comes first, then the place. A tag
        whose row has no equal new row is removed and returned in ``lost``.

        The new rows of a table are read once, whatever the number of tags.
        """
        result = CarriedTags()
        for table, tagged_rows in self._tagged.items():
            new_ids = self._equal_new_rows(table, tagged_rows)
            for tagged in tagged_rows:
                new_id = new_ids.get(tagged.old_id)
                for kind in tagged.kinds:
                    if new_id is not None:
                        cursor = self.conn.execute(
                            "UPDATE tag_associations SET artifact_id = ? "
                            "WHERE evidence_id = ? AND artifact_type = ? AND artifact_id = ?",
                            (new_id, self.evidence_id, kind, tagged.old_id),
                        )
                        result.carried += max(cursor.rowcount, 0)
                        continue
                    names = [
                        row[0] for row in self.conn.execute(
                            "SELECT t.name FROM tag_associations ta JOIN tags t ON t.id = ta.tag_id "
                            "WHERE ta.evidence_id = ? AND ta.artifact_type = ? AND ta.artifact_id = ? "
                            "ORDER BY t.name",
                            (self.evidence_id, kind, tagged.old_id),
                        )
                    ]
                    self.conn.execute(
                        "DELETE FROM tag_associations "
                        "WHERE evidence_id = ? AND artifact_type = ? AND artifact_id = ?",
                        (self.evidence_id, kind, tagged.old_id),
                    )
                    result.lost.extend(
                        LostTag(tag=name, artifact_type=kind, table=table, row=tagged.description)
                        for name in names
                    )
        return result

    def _equal_new_rows(self, table: str, tagged_rows: List[_TaggedRow]) -> Dict[int, int]:
        """The new row of each tagged old row that has an equal one: old id -> new id."""
        compared = self._compared(table)
        references = self._replaced_references(table)
        own = len(compared)
        later = _EMPTY_BEFORE_BY_TABLE.get(table, ())
        # Old rows that wait for a new row, by what they say and then by the
        # columns added later; lowest id last
        waiting: Dict[Tuple[Any, ...], Dict[Tuple[Any, ...], List[int]]] = {}
        for tagged in reversed(tagged_rows):
            waiting.setdefault(tagged.signature, {}).setdefault(tagged.later, []).append(tagged.old_id)
        empty = (None,) * len(later)
        own_values = {signature[:own] for signature in waiting}
        left_out = self._left_out(table)
        select = ", ".join(
            _quote(column) for column in [*compared, *(column for column, _p in references), *later, *left_out]
        )
        # Read to the end before anything else runs on the connection
        candidates = [
            tuple(row) for row in self.conn.execute(
                f"SELECT id, {select} FROM {_quote(table)} WHERE evidence_id = ? AND id > ? ORDER BY id",
                (self.evidence_id, self._marks[table]),
            ) if tuple(row)[1:own + 1] in own_values
        ]
        found: Dict[int, int] = {}
        if left_out:
            found = self._equal_in_every_column(table, tagged_rows, candidates, len(left_out))
            candidates = [row[:-len(left_out)] for row in candidates]
        taken = set(found.values())
        for old_id, new_id in self._found_by_place(table, tagged_rows, candidates).items():
            if old_id not in found and new_id not in taken:
                found[old_id] = new_id
                taken.add(new_id)
        for tagged in tagged_rows:
            if tagged.old_id not in found:
                continue
            by_later = waiting[tagged.signature]
            by_later[tagged.later].remove(tagged.old_id)
            if not by_later[tagged.later]:
                del by_later[tagged.later]
            if not by_later:
                del waiting[tagged.signature]
        for row in candidates:
            if not waiting:
                break
            if int(row[0]) in taken:
                continue
            end = len(row) - len(later)
            signature = self._signature(table, row[1:end], own, references)
            by_later = waiting.get(signature)
            if by_later is None:
                continue
            key = row[end:] if row[end:] in by_later else empty
            old_ids = by_later.get(key)
            if not old_ids:
                continue
            found[old_ids.pop()] = int(row[0])
            if not old_ids:
                del by_later[key]
                if not by_later:
                    del waiting[signature]
        return found

    def _equal_in_every_column(
        self, table: str, tagged_rows: List[_TaggedRow], candidates: List[Tuple[Any, ...]], left_out: int
    ) -> Dict[int, int]:
        """The new rows that equal a tagged row also in the ``left_out``
        columns the extractor leaves out (the last ones of ``candidates``)."""
        waiting: Dict[Tuple[Any, ...], List[int]] = {}
        for tagged in reversed(tagged_rows):
            waiting.setdefault((tagged.signature, tagged.later, tagged.left_out), []).append(tagged.old_id)
        references = self._replaced_references(table)
        own = len(self._compared(table))
        end = 1 + own + len(references)
        found: Dict[int, int] = {}
        for row in candidates:
            signature = self._signature(table, row[1:end], own, references)
            old_ids = waiting.get((signature, row[end:-left_out], row[-left_out:]))
            if old_ids:
                found[old_ids.pop()] = int(row[0])
        return found

    def _found_by_place(
        self, table: str, tagged_rows: List[_TaggedRow], candidates: List[Tuple[Any, ...]]
    ) -> Dict[int, int]:
        """The new rows of the tagged rows with a place (``_note_places``)
        that have as many equal new rows as they had old ones."""
        placed = [tagged for tagged in tagged_rows if tagged.equal_rows]
        if not placed:
            return {}
        references = self._replaced_references(table)
        own = len(self._compared(table))
        end = 1 + own + len(references)
        new_ids: Dict[Tuple[Any, ...], List[int]] = {tagged.signature: [] for tagged in placed}
        for row in candidates:
            ids = new_ids.get(self._signature(table, row[1:end], own, references))
            if ids is not None:
                ids.append(int(row[0]))
        return {
            tagged.old_id: new_ids[tagged.signature][tagged.place]
            for tagged in placed if len(new_ids[tagged.signature]) == tagged.equal_rows
        }


def _is_nullable(conn: sqlite3.Connection, table: str, column: str) -> bool:
    return any(info[1] == column and not info[3] for info in _table_info(conn, table))


def _table_columns(conn: sqlite3.Connection, table: str) -> List[str]:
    return [info[1] for info in _table_info(conn, table)]


def _describe(columns: Sequence[str], values: Sequence[Any]) -> str:
    """A short text that says which row it was, for the log."""
    by_name = dict(zip(columns, values))
    parts = []
    for name in _DESCRIBING_COLUMNS:
        value = by_name.get(name)
        if value not in (None, "") and not isinstance(value, (bytes, bytearray)):
            parts.append(f"{name}={_shortened(value)}")
        if len(parts) == 3:
            break
    if not parts:
        for name, value in by_name.items():
            if name == "value" or name.endswith("_value"):
                continue
            if value not in (None, "") and not isinstance(value, (bytes, bytearray)):
                parts.append(f"{name}={_shortened(value)}")
            if len(parts) == 3:
                break
    return ", ".join(parts)


def _shortened(value: Any) -> str:
    """The value on one line and not longer than ``_DESCRIBED_LENGTH``."""
    text = " ".join(str(value).split())
    return text if len(text) <= _DESCRIBED_LENGTH else text[:_DESCRIBED_LENGTH - 1] + "…"


def remove_images_without_discovery(
    conn: sqlite3.Connection,
    evidence_id: int,
    image_ids: Iterable[int],
    removed_matches: Optional[List[RemovedMatches]] = None,
) -> Tuple[int, List[LostTag]]:
    """Remove those of ``image_ids`` that no extractor finds any more.

    ``images`` has one row per picture (SHA-256), ``image_discoveries`` one
    per find. After an ingestion replaced the finds of an extractor, a
    picture it had found and that has no find left is removed, together
    with its tags and its matches against hash lists (they point at the row
    by its id and would point at nothing). A picture another extractor
    found, or that the ingestion found again, keeps its row and its id. A
    picture that never had a find of this extractor is not looked at.

    Args:
        removed_matches: Gets one entry per removed picture that had matches
            against hash lists, so the caller can name them

    Returns:
        ``(pictures removed, their tags)``
    """
    ids = sorted(set(int(image_id) for image_id in image_ids))
    removed = 0
    lost: List[LostTag] = []
    for start in range(0, len(ids), _ID_BATCH):
        batch = ids[start:start + _ID_BATCH]
        placeholders = ", ".join("?" for _ in batch)
        orphans = conn.execute(
            f"SELECT i.id, i.filename, i.sha256 FROM images i "
            f"WHERE i.evidence_id = ? AND i.id IN ({placeholders}) AND NOT EXISTS ("
            "SELECT 1 FROM image_discoveries d WHERE d.image_id = i.id) ORDER BY i.id",
            [evidence_id, *batch],
        ).fetchall()
        for image_id, filename, sha256 in orphans:
            names = [
                row[0] for row in conn.execute(
                    "SELECT t.name FROM tag_associations ta JOIN tags t ON t.id = ta.tag_id "
                    "WHERE ta.evidence_id = ? AND ta.artifact_type = 'image' AND ta.artifact_id = ? "
                    "ORDER BY t.name",
                    (evidence_id, image_id),
                )
            ]
            if names:
                conn.execute(
                    "DELETE FROM tag_associations "
                    "WHERE evidence_id = ? AND artifact_type = 'image' AND artifact_id = ?",
                    (evidence_id, image_id),
                )
                lost.extend(
                    LostTag(tag=name, artifact_type="image", table="images",
                            row=f"filename={filename}, sha256={sha256}")
                    for name in names
                )
            lists = [
                str(row[0]) for row in conn.execute(
                    "SELECT COALESCE(list_name, db_name) FROM hash_matches "
                    "WHERE evidence_id = ? AND image_id = ? ORDER BY id",
                    (evidence_id, image_id),
                )
            ]
            if lists:
                conn.execute(
                    "DELETE FROM hash_matches WHERE evidence_id = ? AND image_id = ?", (evidence_id, image_id)
                )
                if removed_matches is not None:
                    removed_matches.append(RemovedMatches(
                        row=f"filename={filename}, sha256={sha256}",
                        lists=_shortened(", ".join(dict.fromkeys(lists))),
                        count=len(lists),
                    ))
            conn.execute("DELETE FROM images WHERE id = ?", (image_id,))
            removed += 1
    return removed, lost
