"""
Qt models for the profiles, installations and containers of Firefox (#6, #4).

The three lists differ in their columns only: a column is a header, the text
of its cells and its width.
"""
from __future__ import annotations

import json
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Tuple

from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt
from app.common.gui_text import plain_tooltips

from core.database import (
    container_name,
    get_firefox_containers,
    get_firefox_installs,
    get_firefox_profiles,
)
from core.logging import get_logger

logger = get_logger(__name__)

Row = Dict[str, Any]

# folder_state of a profile -> its text
FOLDER_STATES = {
    "default": "Default folder",
    "custom": "Custom folder",
    "deleted": "Deleted",
    "not_found": "Not found",
    "unresolved": "Not resolved",
}

# A longer text is cut in the table
MAX_CELL_LENGTH = 120
# A longer text is cut in the tooltip and the dialog too: a text of a million
# characters takes seconds to lay out. Copy Record has all of it
MAX_TEXT_LENGTH = 10_000
# Not more than this many sites of a container are shown
MAX_SITES = 200


class Column(NamedTuple):
    """A column of a list."""

    header: str
    text: Callable[[Row], str]
    width: int


def limited(text: str) -> str:
    """A text to show, at most ``MAX_TEXT_LENGTH`` characters of it."""
    if len(text) <= MAX_TEXT_LENGTH:
        return text
    return f"{text[:MAX_TEXT_LENGTH]}\u2026 ({len(text):d} characters)"


def text_of(key: str) -> Callable[[Row], str]:
    """The value of a database column as text, empty for NULL."""
    def text(row: Row) -> str:
        value = row.get(key)
        return "" if value is None else str(value)
    return text


def yes_no(key: str, unknown: str = "") -> Callable[[Row], str]:
    """The text of a flag: Yes, No or ``unknown`` for NULL."""
    def text(row: Row) -> str:
        value = row.get(key)
        return unknown if value is None else ("Yes" if value else "No")
    return text


def folder_state_text(row: Row) -> str:
    state = str(row.get("folder_state") or "")
    return FOLDER_STATES.get(state, state)


def default_text(row: Row) -> str:
    """What the files say about the default profile. From version 67 on an
    installation has a profile of its own; ``Default=1`` counts for an older
    version and where installations share the profiles (Snap, a policy)."""
    texts = []
    if row.get("default_of_installs"):
        texts.append("Of an installation")
    if row.get("is_default"):
        texts.append("Default=1")
    return ", ".join(texts)


def container_name_text(row: Row) -> str:
    return container_name(row) or ""


def internal_text(row: Row) -> str:
    """Whether Firefox made the container for itself and does not show it."""
    value = row.get("is_public")
    return "" if value is None else ("No" if value else "Yes")


def sites_text(row: Row) -> str:
    """The sites that always open in a container, at most ``MAX_SITES``."""
    associations = row.get("site_associations")
    if not associations:
        return ""
    try:
        sites = json.loads(associations)
        text = ", ".join(f"{site['site']}{_subdomains(site)}" for site in sites[:MAX_SITES])
        return text if len(sites) <= MAX_SITES else f"{text} and {len(sites) - MAX_SITES:d} more"
    except (ValueError, TypeError, KeyError, AttributeError):
        return associations[:MAX_CELL_LENGTH]


def _subdomains(site: Row) -> str:
    """null: the file has a value that could not be read."""
    included = site.get("include_subdomains", False)
    if included is None:
        return " (subdomains: unknown)"
    return " (with subdomains)" if included else ""


class FirefoxListModel(QAbstractTableModel):
    """A list of the Profiles sub-tab. Subclasses give the columns and the rows."""

    COLUMNS: List[Column] = []

    def __init__(self, db_manager, evidence_id: int, evidence_label: str, parent=None) -> None:
        super().__init__(parent)
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.evidence_label = evidence_label
        self._all_rows: List[Row] = []
        self._rows: List[Row] = []
        # The texts of the cells shown so far, by row and column: the sites
        # are read from JSON, and a cell is painted many times
        self._texts: Dict[Tuple[int, int], str] = {}

    def _read_rows(self, conn) -> List[Row]:
        raise NotImplementedError

    def load(self, browser_filter: str = "") -> None:
        """Read the rows, all of them or those of one browser."""
        self.beginResetModel()
        try:
            conn = self.db_manager.get_evidence_conn(self.evidence_id, self.evidence_label)
            self._all_rows = self._read_rows(conn)
        except Exception as exc:
            logger.error("Failed to load the rows of %s: %s", type(self).__name__, exc, exc_info=True)
            self._all_rows = []
        self._texts.clear()
        self._rows = [row for row in self._all_rows if not browser_filter or row["browser"] == browser_filter]
        self.endResetModel()

    def get_available_browsers(self) -> List[str]:
        """The browsers of all rows, also of those the filter leaves out."""
        return sorted({row["browser"] for row in self._all_rows if row["browser"]})

    def rows(self) -> List[Row]:
        return self._rows

    def get_row_data(self, index: QModelIndex) -> Row:
        """The row at ``index`` as the database has it."""
        if not index.isValid() or not (0 <= index.row() < len(self._rows)):
            return {}
        return self._rows[index.row()]

    def rowCount(self, parent: QModelIndex = QModelIndex()) -> int:
        return 0 if parent.isValid() else len(self._rows)

    def columnCount(self, parent: QModelIndex = QModelIndex()) -> int:
        return 0 if parent.isValid() else len(self.COLUMNS)

    def headerData(self, section: int, orientation: Qt.Orientation, role: int = Qt.DisplayRole) -> Any:
        if orientation == Qt.Horizontal and role == Qt.DisplayRole and 0 <= section < len(self.COLUMNS):
            return self.COLUMNS[section].header
        return None

    @plain_tooltips
    def data(self, index: QModelIndex, role: int = Qt.DisplayRole) -> Any:
        row = self.get_row_data(index)
        if not row:
            return None
        if role in (Qt.DisplayRole, Qt.ToolTipRole):
            key = (index.row(), index.column())
            text = self._texts.get(key)
            if text is None:
                text = self._texts[key] = limited(self.COLUMNS[index.column()].text(row))
            if role == Qt.DisplayRole and len(text) > MAX_CELL_LENGTH:
                return text[:MAX_CELL_LENGTH - 3] + "..."
            return text
        if role == Qt.UserRole:
            return row
        return None


def browser_text(row: Row) -> str:
    return (row.get("browser") or "").capitalize()


class ProfilesModel(FirefoxListModel):
    """The profiles that ``profiles.ini`` names or whose folder was found."""

    COLUMNS = [
        Column("Browser", browser_text, 90),
        Column("Profile", text_of("profile"), 170),
        Column("Name", text_of("profile_name"), 120),
        Column("Folder State", folder_state_text, 110),
        Column("Default", default_text, 130),
        Column("Last Version", text_of("last_version"), 100),
        Column("In profiles.ini", yes_no("in_profiles_ini", "Not known"), 95),
        Column("Folder", text_of("folder_path"), 300),
        Column("Partition", text_of("folder_partition"), 70),
        Column("Path in profiles.ini", text_of("path_written"), 220),
        Column("Source Path", text_of("source_path"), 280),
        Column("Notes", text_of("notes"), 200),
    ]

    def _read_rows(self, conn) -> List[Row]:
        return get_firefox_profiles(conn, self.evidence_id)


class InstallsModel(FirefoxListModel):
    """The installations of Firefox and the profile each one starts with."""

    COLUMNS = [
        Column("Browser", browser_text, 90),
        Column("Installation", text_of("install_hash"), 150),
        Column("Default Profile", text_of("default_profile"), 140),
        Column("Path of the Profile", text_of("default_path"), 240),
        Column("Reserved", yes_no("is_locked"), 80),
        Column("Source Path", text_of("source_path"), 320),
        Column("Partition", text_of("partition_index"), 70),
    ]

    def _read_rows(self, conn) -> List[Row]:
        return get_firefox_installs(conn, self.evidence_id)


class ContainersModel(FirefoxListModel):
    """The containers of every profile."""

    COLUMNS = [
        Column("Browser", browser_text, 90),
        Column("Profile", text_of("profile"), 170),
        Column("Number", text_of("user_context_id"), 70),
        Column("Name", container_name_text, 180),
        Column("Icon", text_of("icon"), 90),
        Column("Color", text_of("color"), 80),
        Column("Internal", internal_text, 70),
        Column("Sites", sites_text, 260),
        Column("Source Path", text_of("source_path"), 300),
        Column("Partition", text_of("partition_index"), 70),
    ]

    def _read_rows(self, conn) -> List[Row]:
        return get_firefox_containers(conn, self.evidence_id)


def count_states(rows: List[Row]) -> Dict[Optional[str], int]:
    """How many profiles have each state of their folder."""
    counts: Dict[Optional[str], int] = {}
    for row in rows:
        counts[row.get("folder_state")] = counts.get(row.get("folder_state"), 0) + 1
    return counts
