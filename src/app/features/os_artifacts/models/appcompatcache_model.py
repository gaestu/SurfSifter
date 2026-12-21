"""Qt model for the AppCompatCache (ShimCache) table (issue #18).

Shows the rows ``presence:shimcache`` that Registry Reader writes for the
entries of the AppCompatCache value of a SYSTEM hive: per hive, partition and
control set in the order of the stored list. The details are read from
``extra_json``; a missing value is an empty cell.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt
from app.common.gui_text import plain_tooltips

from core.database import DatabaseManager
from core.logging import get_logger

from ._registry_values import csv_value, extra_of, numeric_or_none, shown_value, utc_second

logger = get_logger(__name__)


def executed_flag_text(value: Any) -> str:
    """``Set`` / ``Not set`` for the flag of Windows Vista to 8.1, empty
    where the layout has none. Not ``Yes`` / ``No``: the bit is not described
    by Microsoft, and a bit that is not set does not show that the program
    was not run."""
    if value is True:
        return "Set"
    if value is False:
        return "Not set"
    return ""


def _order_key(row: Dict[str, Any]) -> tuple:
    """Hive, partition, control set, position as a number, then the stored order."""
    extra = row["extra"]
    partition = row["partition_index"]
    control_set = extra.get("control_set")
    position = numeric_or_none(extra.get("position"))
    return (
        str(row["hive"]),
        partition is None,
        partition if isinstance(partition, int) else 0,
        "" if control_set is None else str(control_set),
        position is None,
        position if position is not None else 0,
        row["id"],
    )


class AppCompatCacheModel(QAbstractTableModel):
    """Qt model for the rows of type ``presence:shimcache`` of os_indicators."""

    INDICATOR_TYPE = "presence:shimcache"

    HEADERS = [
        "Position",
        "Program Path",
        "File Last Modified (UTC)",
        "Executed Flag",
        "Control Set",
        "Layout",
        "Hive",
        "Partition",
    ]

    COL_POSITION = 0
    COL_PROGRAM_PATH = 1
    COL_FILE_MODIFIED = 2
    COL_EXECUTED_FLAG = 3
    COL_CONTROL_SET = 4
    COL_LAYOUT = 5
    COL_HIVE = 6
    # Partition the hive was read from (issue #93)
    COL_PARTITION = 7

    # The CSV export: the columns of the table, then these
    CSV_HEADERS = [*HEADERS, "Key Path", "Insert Flags", "Shim Flags", "File Size", "Package"]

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
        """Load the rows from the database, put them in order and apply the filter."""
        # Read by the tab to retry a failed load (issue #68)
        self.load_failed = False
        self._total = 0
        try:
            conn = self.db_manager.get_evidence_conn(
                self.evidence_id, self.evidence_label
            )
            if not conn:
                logger.warning("No evidence connection for AppCompatCache")
                self._rows = []
                return

            # Control set and position are in extra_json, which may not be
            # JSON: the order is made below, not by SQLite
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
            parsed_rows.sort(key=_order_key)

            self._total = len(parsed_rows)
            self._rows = self._apply_filters(parsed_rows)

        except Exception as e:
            logger.exception("Failed to load AppCompatCache data: %s", e)
            self.load_failed = True
            self._rows = []
            self._total = 0

    def _apply_filters(self, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Keep the rows whose program path holds the search text (any case)."""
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
            if col == self.COL_POSITION:
                return shown_value(extra.get("position"))
            if col == self.COL_PROGRAM_PATH:
                return row["value"]
            if col == self.COL_FILE_MODIFIED:
                return utc_second(extra.get("file_modified_utc"))
            if col == self.COL_EXECUTED_FLAG:
                return executed_flag_text(extra.get("executed_flag"))
            if col == self.COL_CONTROL_SET:
                return shown_value(extra.get("control_set"))
            if col == self.COL_LAYOUT:
                return shown_value(extra.get("layout"))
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
        stored, the time not cut. None for a row that is not there."""
        row_data = self.get_row_data(row)
        if row_data is None:
            return None
        extra = row_data["extra"]
        return [csv_value(value) for value in (
            extra.get("position"),
            row_data["value"],
            extra.get("file_modified_utc"),
            executed_flag_text(extra.get("executed_flag")),
            extra.get("control_set"),
            extra.get("layout"),
            row_data["hive"],
            row_data["partition_index"],
            row_data["path"],
            extra.get("insert_flags"),
            extra.get("shim_flags"),
            extra.get("file_size"),
            extra.get("package"),
        )]

    def total_count(self) -> int:
        """Rows of the evidence before the filter."""
        return self._total
