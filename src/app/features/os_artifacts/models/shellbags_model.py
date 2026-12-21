"""Qt model for the Shellbags table (issue #17).

Shows the rows ``shellbag:folder_access`` that Registry Reader writes for the
BagMRU entries of a user hive (NTUSER.DAT, UsrClass.dat), in the order they
were stored. The details are read from ``extra_json``; a missing value is an
empty cell.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt
from app.common.gui_text import plain_tooltips

from core.database import DatabaseManager
from core.logging import get_logger

from ._registry_values import csv_value, extra_of, shown_value, utc_second

logger = get_logger(__name__)


class ShellbagsModel(QAbstractTableModel):
    """Qt model for the rows of type ``shellbag:folder_access`` of os_indicators."""

    INDICATOR_TYPE = "shellbag:folder_access"

    HEADERS = [
        "Folder Path",
        "Item Type",
        "Key Last Written (UTC)",
        "Parent Key Last Written (UTC)",
        "MRU Position",
        "Item Modified (UTC)",
        "Item Created (UTC)",
        "Item Accessed (UTC)",
        "Hive",
        "Partition",
    ]

    COL_FOLDER_PATH = 0
    COL_ITEM_TYPE = 1
    COL_KEY_LAST_WRITTEN = 2
    COL_PARENT_KEY_LAST_WRITTEN = 3
    COL_MRU_POSITION = 4
    COL_ITEM_MODIFIED = 5
    COL_ITEM_CREATED = 6
    COL_ITEM_ACCESSED = 7
    COL_HIVE = 8
    # Partition the hive was read from (issue #93)
    COL_PARTITION = 9

    # The CSV export: the columns of the table, then these
    CSV_HEADERS = [*HEADERS, "Key Path", "Value Name", "Node Slot"]

    # Column -> key of extra_json that holds a stored ISO time
    _TIME_KEYS = {
        COL_KEY_LAST_WRITTEN: "key_last_modified_utc",
        COL_PARENT_KEY_LAST_WRITTEN: "parent_key_last_modified_utc",
        COL_ITEM_MODIFIED: "item_modified_utc",
        COL_ITEM_CREATED: "item_created_utc",
        COL_ITEM_ACCESSED: "item_accessed_utc",
    }

    def __init__(
        self,
        db_manager: DatabaseManager,
        evidence_id: int,
        evidence_label: str,
        case_data=None,
        parent=None,
    ):
        super().__init__(parent)
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.evidence_label = evidence_label
        # Not used (the rows are not tagged); taken so that the models of
        # the tab are made the same way
        self.case_data = case_data

        self._rows: List[Dict[str, Any]] = []
        self._total = 0
        self._search_text: str = ""

        self._load_data()

    def _load_data(self) -> None:
        """Load the rows from the database and apply the filter."""
        # Read by the tab to retry a failed load (issue #68)
        self.load_failed = False
        self._total = 0
        try:
            conn = self.db_manager.get_evidence_conn(
                self.evidence_id, self.evidence_label
            )
            if not conn:
                logger.warning("No evidence connection for Shellbags")
                self._rows = []
                return

            sql = """
                SELECT id, value, path, hive, extra_json, partition_index
                FROM os_indicators
                WHERE type = ?
                ORDER BY id
            """
            raw_rows = conn.execute(sql, (self.INDICATOR_TYPE,)).fetchall()

            parsed_rows = []
            for row_id, value, path, hive, extra_json_str, partition_index in raw_rows:
                parsed_rows.append({
                    "id": row_id,
                    "value": "" if value is None else value,
                    "path": path or "",
                    "hive": hive or "",
                    # None: written before the partition was recorded (#93)
                    "partition_index": partition_index,
                    "extra": extra_of(extra_json_str),
                })

            self._total = len(parsed_rows)
            self._rows = self._apply_filters(parsed_rows)

        except Exception as e:
            logger.exception("Failed to load shellbag data: %s", e)
            self.load_failed = True
            self._rows = []
            self._total = 0

    def _apply_filters(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Keep the rows whose folder path holds the search text (any case)."""
        if not self._search_text:
            return rows
        search_lower = self._search_text.lower()
        return [r for r in rows if search_lower in str(r["value"]).lower()]

    # ------------------------------------------------------------------
    # Qt model interface
    # ------------------------------------------------------------------

    def rowCount(self, parent: QModelIndex = QModelIndex()) -> int:
        if parent.isValid():
            return 0
        return len(self._rows)

    def columnCount(self, parent: QModelIndex = QModelIndex()) -> int:
        if parent.isValid():
            return 0
        return len(self.HEADERS)

    @plain_tooltips
    def data(self, index: QModelIndex, role: int = Qt.DisplayRole) -> Any:
        if not index.isValid() or not (0 <= index.row() < len(self._rows)):
            return None

        row = self._rows[index.row()]
        col = index.column()

        if role == Qt.DisplayRole:
            extra = row["extra"]
            if col == self.COL_FOLDER_PATH:
                return row["value"]
            if col == self.COL_ITEM_TYPE:
                shell_type = extra.get("shell_type")
                return "" if shell_type is None else str(shell_type)
            if col in self._TIME_KEYS:
                return utc_second(extra.get(self._TIME_KEYS[col]))
            if col == self.COL_MRU_POSITION:
                return shown_value(extra.get("mru_position"))
            if col == self.COL_HIVE:
                return row["hive"]
            if col == self.COL_PARTITION:
                return shown_value(row["partition_index"])

        elif role == Qt.UserRole:
            return row

        return None

    def headerData(self, section: int, orientation: Qt.Orientation, role: int = Qt.DisplayRole) -> Any:
        if role != Qt.DisplayRole:
            return None
        if orientation == Qt.Horizontal and 0 <= section < len(self.HEADERS):
            return self.HEADERS[section]
        return None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def set_filters(self, search_text: str = "") -> None:
        """Apply the filter and reload."""
        self._search_text = search_text
        self.reload()

    def reload(self) -> None:
        self.beginResetModel()
        self._load_data()
        self.endResetModel()

    def get_row_data(self, row: int) -> Optional[Dict[str, Any]]:
        if 0 <= row < len(self._rows):
            return self._rows[row]
        return None

    def csv_row(self, row: int) -> Optional[List[Any]]:
        """The values of a shown row in the order of ``CSV_HEADERS``: as
        stored, the times not cut. None for a row that is not there."""
        row_data = self.get_row_data(row)
        if row_data is None:
            return None
        extra = row_data["extra"]
        return [csv_value(value) for value in (
            row_data["value"],
            extra.get("shell_type"),
            extra.get("key_last_modified_utc"),
            extra.get("parent_key_last_modified_utc"),
            extra.get("mru_position"),
            extra.get("item_modified_utc"),
            extra.get("item_created_utc"),
            extra.get("item_accessed_utc"),
            row_data["hive"],
            row_data["partition_index"],
            row_data["path"],
            extra.get("value_name"),
            extra.get("node_slot"),
        )]

    def total_count(self) -> int:
        """Rows of the evidence before the filter."""
        return self._total
