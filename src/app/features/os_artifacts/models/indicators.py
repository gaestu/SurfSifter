"""
Indicators table model for registry/system artifact indicators.

Displays OS-level detection indicators with filtering support.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Tuple, TYPE_CHECKING

from PySide6.QtCore import QAbstractTableModel, QModelIndex, Qt

from app.common.gui_text import plain_tooltips

if TYPE_CHECKING:
    from app.data.case_data import CaseDataAccess


class IndicatorsTableModel(QAbstractTableModel):
    headers = [
        "Type",
        "Name",
        "Value",
        "Path",
        "Hive",
        "Confidence",
        "Detected",
        "Provenance",
        "Partition",
    ]

    # Partition the hive or plist was read from (issue #93)
    COL_PARTITION = 8

    def __init__(self, case_data: Optional[CaseDataAccess] = None) -> None:
        super().__init__()
        self.case_data = case_data
        self.evidence_id: Optional[int] = None
        self._rows: List[Dict[str, Any]] = []
        self._filter_type: Optional[str] = None
        # Types whose rows are left out (those with a subtab of their own)
        self._excluded_types: Tuple[str, ...] = ()

    def rowCount(self, parent: QModelIndex = QModelIndex()) -> int:  # noqa: N802
        if parent.isValid():
            return 0
        return len(self._rows)

    def columnCount(self, parent: QModelIndex = QModelIndex()) -> int:  # noqa: N802
        return len(self.headers)

    @plain_tooltips
    def data(self, index: QModelIndex, role: int = Qt.DisplayRole) -> Any:  # noqa: N802
        if not index.isValid() or not (0 <= index.row() < len(self._rows)):
            return None
        row = self._rows[index.row()]
        if role == Qt.DisplayRole:
            mapping = [
                "type",
                "name",
                "value",
                "path",
                "hive",
                "confidence",
                "detected_at_utc",
                "provenance",
                "partition_index",
            ]
            key = mapping[index.column()]
            if index.column() == self.COL_PARTITION:
                # NULL: row written before the partition was recorded
                value = row.get(key)
                return "" if value is None else str(value)
            return row.get(key, "")
        if role == Qt.UserRole:
            return row
        return None

    def headerData(self, section: int, orientation: Qt.Orientation, role: int = Qt.DisplayRole) -> Any:  # noqa: N802
        if role != Qt.DisplayRole:
            return None
        if orientation == Qt.Horizontal and 0 <= section < len(self.headers):
            return self.headers[section]
        return None

    def set_case_data(self, case_data: Optional[CaseDataAccess]) -> None:
        self.case_data = case_data
        self.evidence_id = None
        self._rows = []
        self.layoutChanged.emit()

    def set_evidence(self, evidence_id: Optional[int]) -> None:
        self.evidence_id = evidence_id
        self.reload()

    def set_filter_type(self, indicator_type: Optional[str]) -> None:
        self._filter_type = indicator_type if indicator_type else None
        self.reload()

    def set_filters(
        self, indicator_type: Optional[str], excluded_types: Sequence[str] = (),
    ) -> None:
        """Show one type (None: all) without the rows of ``excluded_types``."""
        self._filter_type = indicator_type if indicator_type else None
        self._excluded_types = tuple(excluded_types)
        self.reload()

    def reload(self) -> None:
        if not self.case_data or self.evidence_id is None:
            self.beginResetModel()
            self._rows = []
            self.endResetModel()
            return
        self.beginResetModel()
        self._rows = self.case_data.iter_indicators(
            int(self.evidence_id),
            indicator_type=self._filter_type,
            exclude_types=self._excluded_types,
        )
        self.endResetModel()
