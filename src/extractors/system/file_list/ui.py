"""
Status widget of the File List extractor.

The file list is generated with SleuthKit fls; there are no options to configure.
"""

from pathlib import Path
from PySide6.QtWidgets import QWidget, QVBoxLayout, QLabel

from .sleuthkit_utils import get_sleuthkit_bin


class FileListStatusWidget(QWidget):
    """
    Status widget showing the file list of the evidence.

    Displays:
    - Whether SleuthKit fls was found (required to generate the file list)
    - Number of entries in the database
    - Source of the entries and the time they were written
    """

    def __init__(
        self,
        parent,
        output_dir: Path,
        evidence_conn,
        evidence_id: int
    ):
        super().__init__(parent)
        self.output_dir = output_dir
        self.evidence_conn = evidence_conn
        self.evidence_id = evidence_id
        self._setup_ui()
        self._load_status()

    def _setup_ui(self):
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        self._status_label = QLabel("Loading...")
        self._status_label.setWordWrap(True)
        layout.addWidget(self._status_label)

    def _load_status(self):
        """Load and display the current file list status."""
        status_parts = []

        fls_path = get_sleuthkit_bin("fls")
        if fls_path:
            status_parts.append(f"SleuthKit: {fls_path}")
        else:
            status_parts.append(
                "SleuthKit (fls) not found (bundled or PATH) - required to generate the file list"
            )

        # One row per source: an older case can hold rows of the removed CSV
        # import (ftk, encase, generic) next to rows generated with fls.
        cursor = self.evidence_conn.cursor()
        cursor.execute(
            '''
            SELECT
                COALESCE(import_source, 'unknown') AS source,
                COUNT(*) AS total,
                MAX(import_timestamp) AS last_written
            FROM file_list
            WHERE evidence_id = ?
            GROUP BY source
            ORDER BY source
            ''',
            (self.evidence_id,)
        )
        rows = cursor.fetchall()

        if rows:
            count = sum(row[1] for row in rows)
            status_parts.append(f"Database: {count:,} entries")
            if len(rows) == 1:
                status_parts.append(f"Source: {rows[0][0]}")
            else:
                sources = ", ".join(f"{row[0]} ({row[1]:,})" for row in rows)
                status_parts.append(f"Sources: {sources}")

            timestamp = max((row[2] for row in rows if row[2]), default=None)
            if timestamp:
                # Simplify timestamp display
                try:
                    from datetime import datetime
                    dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
                    timestamp = dt.strftime("%Y-%m-%d %H:%M")
                except (ValueError, AttributeError):
                    pass
            status_parts.append(f"Last written: {timestamp or 'unknown'}")
        else:
            status_parts.append("Database: No entries")

        self._status_label.setText("\n".join(status_parts))

    def refresh(self):
        """Refresh status display."""
        self._load_status()
