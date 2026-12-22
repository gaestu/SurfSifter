"""
Database helpers for the profiles, installations and containers of Firefox
(tables of migration 0024, issues #6 and #4).

``add_container_texts`` gives the name of a container for the rows of other
tables (cookies, tabs, site data), which hold its number only.
"""
from __future__ import annotations

import sqlite3
from typing import Any, Dict, Iterable, List, Mapping, Optional, Tuple

from ..schema import TABLE_SCHEMAS
from .generic import insert_rows

__all__ = [
    "ContainerLabels",
    "add_container_texts",
    "container_name",
    "get_container_labels",
    "get_firefox_containers",
    "get_firefox_installs",
    "get_firefox_profiles",
    "insert_firefox_containers",
    "insert_firefox_installs",
    "insert_firefox_profiles",
    "user_context_id_or_none",
]

# The containers Firefox makes itself, by the text ids containers.json has had
# for them (l10nID up to version 4 of the file, l10nId from version 5 on)
_DEFAULT_NAMES = {
    "userContextPersonal.label": "Personal",
    "userContextWork.label": "Work",
    "userContextBanking.label": "Banking",
    "userContextShopping.label": "Shopping",
    "user-context-personal": "Personal",
    "user-context-work": "Work",
    "user-context-banking": "Banking",
    "user-context-shopping": "Shopping",
    "user-context-personal2": "Personal",
    "user-context-work2": "Work",
    "user-context-banking2": "Banking",
    "user-context-shopping2": "Shopping",
}
# From this version of the file on, a default container has no text id: its
# number tells which one it is
_VERSION_WITHOUT_LABELS = 8
_DEFAULT_BY_NUMBER = {1: "Personal", 2: "Work", 3: "Banking", 4: "Shopping"}

# The folders below a profile folder that hold files of the profile, lower case
PROFILE_SUBFOLDERS = frozenset({
    "bookmarkbackups",
    "sessionstore-backups",
    "storage",
    "extensions",
    "weave",
    "cache2",
})

# nsContentUtils: the container is an unsigned 32-bit number
_MAX_USER_CONTEXT_ID = 2**32 - 1


def user_context_id_or_none(value: Any) -> Optional[int]:
    """The number of a container from a value of the evidence (a JSON value, or
    the text of an ``originAttributes`` suffix), None if it is no such number."""
    if isinstance(value, bool):
        return None
    if isinstance(value, str):
        if not (value.isascii() and value.isdigit() and len(value) <= 10):
            return None
        value = int(value)
    if not isinstance(value, int) or not 0 <= value <= _MAX_USER_CONTEXT_ID:
        return None
    return value


def container_name(row: Mapping[str, Any]) -> Optional[str]:
    """
    The name of a container of ``firefox_containers``.

    A container the user made or renamed has a name in the file. For one that
    Firefox made, it is the English name of its text id, or of its number in a
    file of version 8 or later, which has no text for it.

    Returns:
        The name, None if the file does not tell it
    """
    if row["name"]:
        return row["name"]
    if row["l10n_id"]:
        return _DEFAULT_NAMES.get(row["l10n_id"])
    if (row["file_version"] or 0) >= _VERSION_WITHOUT_LABELS:
        return _DEFAULT_BY_NUMBER.get(row["user_context_id"])
    return None


def insert_firefox_profiles(conn: sqlite3.Connection, evidence_id: int, rows: Iterable[Dict[str, Any]]) -> int:
    """Insert profiles; returns the number of rows."""
    return insert_rows(conn, TABLE_SCHEMAS["firefox_profiles"], evidence_id, rows)


def insert_firefox_installs(conn: sqlite3.Connection, evidence_id: int, rows: Iterable[Dict[str, Any]]) -> int:
    """Insert installations; returns the number of rows."""
    return insert_rows(conn, TABLE_SCHEMAS["firefox_installs"], evidence_id, rows)


def insert_firefox_containers(conn: sqlite3.Connection, evidence_id: int, rows: Iterable[Dict[str, Any]]) -> int:
    """Insert containers; returns the number of rows."""
    return insert_rows(conn, TABLE_SCHEMAS["firefox_containers"], evidence_id, rows)


def _rows(conn: sqlite3.Connection, table: str, evidence_id: int, order: str) -> List[Dict[str, Any]]:
    cursor = conn.cursor()
    cursor.row_factory = sqlite3.Row
    return [dict(row) for row in cursor.execute(
        f"SELECT * FROM {table} WHERE evidence_id = ? ORDER BY {order}", (evidence_id,)
    )]


def get_firefox_profiles(conn: sqlite3.Connection, evidence_id: int) -> List[Dict[str, Any]]:
    """The profiles of an evidence, in the order of their files."""
    return _rows(conn, "firefox_profiles", evidence_id, "partition_index, source_path, id")


def get_firefox_installs(conn: sqlite3.Connection, evidence_id: int) -> List[Dict[str, Any]]:
    """The installations of an evidence, in the order of their files."""
    return _rows(conn, "firefox_installs", evidence_id, "partition_index, source_path, id")


def get_firefox_containers(conn: sqlite3.Connection, evidence_id: int) -> List[Dict[str, Any]]:
    """The containers of an evidence, by profile and number."""
    return _rows(conn, "firefox_containers", evidence_id, "partition_index, source_path, user_context_id, id")


class ContainerLabels:
    """
    The containers of an evidence, to show their names in other tables.

    The number of a container is unique within one profile only. The profile
    is told by the partition and the folder: two profiles can have the same
    name.
    """

    def __init__(self, containers: Iterable[Mapping[str, Any]] = ()) -> None:
        self._names: Dict[Tuple[Optional[int], str], Dict[int, Optional[str]]] = {}
        for row in containers:
            folder = _parent(_folder_path(row["source_path"]))
            names = self._names.setdefault((row["partition_index"], folder), {})
            names.setdefault(row["user_context_id"], container_name(row))

    def name(self, user_context_id: Any, source_path: Optional[str], partition_index: Optional[int]) -> Optional[str]:
        """The name of a container for a file of its profile, None if the
        containers of that profile are not known or have no such number."""
        path = _folder_path(source_path or "")
        end = path.rfind("/")
        while end > 0 and self._names:
            names = self._names.get((partition_index, path[:end]))
            if names is not None:
                # A profile can lie in a folder with other profiles below it
                # (a home folder): only its own files get its names
                inside, below, _ = path[end + 1:].partition("/")
                if not below or inside.lower() in PROFILE_SUBFOLDERS:
                    return names.get(user_context_id)
            end = path.rfind("/", 0, end)
        return None

    def text(self, user_context_id: Any, source_path: Optional[str], partition_index: Optional[int]) -> str:
        """
        The text of the column Container: ``Work (2)``, ``Container 7`` if the
        name is not known, and empty outside every container (0) and where the
        source does not say it (NULL).
        """
        if not user_context_id:
            return ""
        name = self.name(user_context_id, source_path, partition_index)
        return f"{name} ({user_context_id})" if name else f"Container {user_context_id}"


def get_container_labels(conn: sqlite3.Connection, evidence_id: int) -> ContainerLabels:
    """The containers of an evidence, to show their names in other tables."""
    cursor = conn.cursor()
    cursor.row_factory = sqlite3.Row
    return ContainerLabels(cursor.execute(
        "SELECT source_path, partition_index, user_context_id, name, l10n_id, file_version "
        "FROM firefox_containers WHERE evidence_id = ? ORDER BY id", (evidence_id,)
    ))


def add_container_texts(conn: sqlite3.Connection, evidence_id: int, rows: Iterable[Dict[str, Any]]) -> None:
    """
    Set ``container`` of each row to the text of the column Container
    (``ContainerLabels.text``).

    Args:
        conn: Evidence database connection
        evidence_id: Evidence ID
        rows: Rows with ``user_context_id``, ``source_path`` and
            ``partition_index``; a row without a container gets an empty text
    """
    rows = list(rows)
    # Only Firefox has containers: most evidences need no second query
    needed = any(row.get("user_context_id") for row in rows)
    labels = get_container_labels(conn, evidence_id) if needed else ContainerLabels()
    for row in rows:
        row["container"] = labels.text(
            row.get("user_context_id"), row.get("source_path"), row.get("partition_index"),
        )


def _folder_path(path: str) -> str:
    """A file list path without a ``/`` in front: a list has it or not."""
    return path.lstrip("/")


def _parent(path: str) -> str:
    return path.rpartition("/")[0]
