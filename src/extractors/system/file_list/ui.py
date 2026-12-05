"""
Status widget of the File List extractor.

The file list is generated with SleuthKit fls for an E01 image and by a
folder walk for directory evidence; there are no options to configure.
"""

import sqlite3
import threading
from datetime import datetime
from pathlib import Path
from typing import List, Optional

from PySide6.QtCore import QObject, Qt, Signal
from PySide6.QtWidgets import QWidget, QVBoxLayout, QLabel

from core.logging import get_logger

from .run_status import (
    coverage_text,
    is_folder_manifest,
    last_run_text,
    left_out_text,
    read_manifest,
)
from .sleuthkit_utils import get_sleuthkit_bin

LOGGER = get_logger("extractors.system.file_list.ui")

# One row per source: an older case can hold rows of the removed CSV import
# (ftk, encase, generic) next to rows generated with fls. On a file list of a
# million entries this takes about a second, so it is read off the GUI thread.
_COUNT_SQL = '''
    SELECT
        COALESCE(import_source, 'unknown') AS source,
        COUNT(*) AS total,
        MAX(import_timestamp) AS last_written
    FROM file_list
    WHERE evidence_id = ?
    GROUP BY source
    ORDER BY source
'''

LOADING_TEXT = "Database: loading..."


def _database_file(conn) -> Optional[str]:
    """File of the main database of a connection, or None (in memory, unknown)."""
    try:
        for _seq, name, path in conn.execute("PRAGMA database_list").fetchall():
            if name == "main":
                return path or None
    except Exception:
        return None
    return None


def _count_rows(db_file: str, evidence_id: int) -> List[tuple]:
    """Run the count on a read-only connection of its own (any thread)."""
    conn = sqlite3.connect(f"{Path(db_file).as_uri()}?mode=ro", uri=True, timeout=5)
    try:
        return [tuple(row) for row in conn.execute(_COUNT_SQL, (evidence_id,)).fetchall()]
    finally:
        conn.close()


def _database_lines(rows: List[tuple]) -> List[str]:
    """Lines of the status for the counted rows."""
    if not rows:
        return ["Database: No entries"]

    lines = [f"Database: {sum(row[1] for row in rows):,} entries"]
    if len(rows) == 1:
        lines.append(f"Source: {rows[0][0]}")
    else:
        lines.append("Sources: " + ", ".join(f"{row[0]} ({row[1]:,})" for row in rows))

    timestamp = max((row[2] for row in rows if row[2]), default=None)
    if timestamp:
        # Simplify timestamp display
        try:
            dt = datetime.fromisoformat(timestamp.replace('Z', '+00:00'))
            timestamp = dt.strftime("%Y-%m-%d %H:%M")
        except (ValueError, AttributeError):
            pass
    lines.append(f"Last written: {timestamp or 'unknown'}")
    return lines


class _CountSignals(QObject):
    """Carries the result of a background count to the GUI thread."""
    done = Signal(int, object)  # generation, list of lines


class FileListStatusWidget(QWidget):
    """
    Status widget showing the file list of the evidence.

    Displays:
    - Whether SleuthKit fls was found (required to generate the file list)
    - Number of entries in the database
    - Source of the entries and the time they were written
    - From manifest.json of the last run: how many partitions are in the
      file list (naming the others), and the outcome when it was not ok
    - For directory evidence, in place of the SleuthKit and partition lines:
      that the list comes from a folder walk, whether the file times are
      stored, and what the last walk left out

    The entries are counted on a background thread with a read-only
    connection of its own ("Database: loading..." until then); the other
    lines are shown at once. The text is plain text: partition names and
    fls error text come from the evidence.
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
        self._generation = 0
        self._database_lines: List[str] = [LOADING_TEXT]
        self._other_lines: tuple = ([], [])
        self._signals = _CountSignals(self)  # deleted with the widget
        self._signals.done.connect(self._on_counted)
        self._setup_ui()
        self._load_status()

    def _setup_ui(self):
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        self._status_label = QLabel("Loading...")
        self._status_label.setTextFormat(Qt.PlainText)
        self._status_label.setWordWrap(True)
        layout.addWidget(self._status_label)

    def is_loading(self) -> bool:
        """True while the entries are being counted."""
        return self._database_lines == [LOADING_TEXT]

    def _load_status(self):
        """Show the status now and count the entries in the background."""
        manifest = read_manifest(self.output_dir)
        folder_options = self._folder_options()
        after = []
        if folder_options is not None or is_folder_manifest(manifest):
            # Directory evidence: listed by a folder walk, fls is not used
            before = ["Generated by: folder walk (directory evidence; no deleted files, no inodes)"]
            if is_folder_manifest(manifest):
                stored = manifest.get("file_times") == "stored"
                accessed = manifest.get("accessed_time") == "stored"
            else:
                # No run yet: what the record of the folder lets expect
                stored = bool((folder_options or {}).get("store_file_times"))
                accessed = (folder_options or {}).get("writable_when_added") is False
            if not stored:
                before.append("File times: not stored")
            elif accessed:
                before.append("File times: stored (given as the original times when the folder was added)")
            else:
                before.append(
                    "File times: stored, without the accessed time (given as the original times "
                    "when the folder was added; the accessed time is stored only for a folder "
                    "on a read-only file system)"
                )
            if is_folder_manifest(manifest):
                left_out = left_out_text(manifest.get("left_out"), examples=0)
                if left_out:
                    after.append(f"Last walk: {left_out}")
        else:
            fls_path = get_sleuthkit_bin("fls")
            if fls_path:
                before = [f"SleuthKit: {fls_path}"]
            else:
                before = ["SleuthKit (fls) not found (bundled or PATH) - required to generate the file list"]
            if manifest is not None:
                coverage = coverage_text(manifest)
                if coverage:
                    after.append(f"Partitions: {coverage}")
        if manifest is not None:
            last_run = last_run_text(manifest)
            if last_run:
                after.append(last_run)

        self._other_lines = (before, after)
        self._generation += 1
        generation = self._generation
        self._database_lines = [LOADING_TEXT]
        self._show()

        db_file = _database_file(self.evidence_conn)
        if db_file is None:
            # No file to open a second connection on: count here
            self._on_counted(generation, self._count_on_this_thread())
            return

        signals, evidence_id = self._signals, self.evidence_id

        def count() -> None:
            try:
                lines = _database_lines(_count_rows(db_file, evidence_id))
            except Exception as exc:
                LOGGER.warning("File list status: entries could not be counted: %s", exc)
                lines = [f"Database: entries could not be counted ({type(exc).__name__})"]
            try:
                signals.done.emit(generation, lines)
            except RuntimeError:
                pass  # the widget is gone

        threading.Thread(target=count, name="file-list-status", daemon=True).start()

    def _folder_options(self) -> Optional[dict]:
        """
        The record of a folder evidence (how it was added), or None.

        Only directory evidence has one; an image, and a database that has
        no such table, give None. One row by its key: read on this thread.
        """
        from core.database.helpers.folder_evidence import get_folder_evidence_options

        try:
            return get_folder_evidence_options(self.evidence_conn, self.evidence_id)
        except Exception:
            return None

    def _count_on_this_thread(self) -> List[str]:
        try:
            rows = self.evidence_conn.execute(_COUNT_SQL, (self.evidence_id,)).fetchall()
            return _database_lines([tuple(row) for row in rows])
        except Exception as exc:
            LOGGER.warning("File list status: entries could not be counted: %s", exc)
            return [f"Database: entries could not be counted ({type(exc).__name__})"]

    def _on_counted(self, generation: int, lines: list) -> None:
        """Show the counted entries, unless a newer refresh has started."""
        if generation != self._generation:
            return
        self._database_lines = list(lines)
        self._show()

    def _show(self) -> None:
        before, after = self._other_lines
        try:
            self._status_label.setText("\n".join([*before, *self._database_lines, *after]))
        except RuntimeError:
            pass  # the widget was deleted while the entries were counted

    def refresh(self):
        """Refresh status display."""
        self._load_status()
