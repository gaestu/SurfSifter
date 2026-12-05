"""
Add Folder dialog - add a folder (directory evidence) to the case.

An E01 image is added with Add Evidence. A folder (a mounted image, a
logical copy) has no disk image behind it: the form asks for what an image
would give by itself, and says what a folder cannot give.

- The evidence name: the folder name by default. It names the evidence's
  folder in the case, so it must differ from the names already in the case.
- Whether the file times of the folder are the original times. Only then
  are they stored in the file list; on a copied folder the times can be
  those of the copy.
- A folder that can be written to, or of which that is not known, is added
  with a warning. Nothing is written to test it: the operating system is
  asked whether the file system is read-only and whether the user may write.

The dialog changes nothing. The caller reads the choices with
``folder_path()``, ``resolved_folder()``, ``evidence_label()``,
``store_file_times()`` and ``writable()`` after ``exec()`` returned
``Accepted``.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Iterable, Optional

from PySide6.QtCore import Qt
from PySide6.QtWidgets import (
    QCheckBox,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QFormLayout,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QPushButton,
    QWidget,
)

from app.common.screen_fit import limit_to_screen
from app.common.widgets import add_dialog_body
from core.database import slugify_label
from core.evidence_fs import resolved_folder_path

__all__ = [
    "AddFolderEvidenceDialog",
    "MAX_LABEL_LENGTH",
    "folder_problem",
    "is_writable",
    "label_problem",
]

# The name becomes a folder name in the case, and is in the name of the
# evidence database inside that folder
MAX_LABEL_LENGTH = 64

# Not usable as a folder name on Windows, whatever the case of the letters.
# A case folder can be moved to a Windows workstation.
_RESERVED_NAMES = frozenset(
    ["con", "prn", "aux", "nul"]
    + [f"com{number}" for number in range(1, 10)]
    + [f"lpt{number}" for number in range(1, 10)]
)

FILE_TIMES_TEXT = "The file times of this folder are the original times (for example a mounted image)"
FILE_TIMES_HINT = (
    "Checked: the modified, accessed and created times of the files are stored in the "
    "file list. Unchecked: the times stay empty. On a copied folder the times can be "
    "those of the copy."
)
LIMITS_TEXT = (
    "A folder has no disk image behind it. Its file list is made by walking the folder: "
    "deleted files and unallocated space are not available, links are not followed, "
    "and special files are not listed. The files are read from the folder as it is "
    "when an extractor runs."
)
WRITABLE_TEXT = (
    "This folder can be written to. SurfSifter only reads from it, but another program "
    "can change its files, and the operating system can update access times when "
    "files and folders are read. Prefer a read-only mount or a write-protected copy. "
    "The folder can be added as it is; that it could be written to is recorded in the "
    "case audit log."
)
WRITABLE_UNKNOWN_TEXT = (
    "It is not known whether this folder can be written to: it is not on a file system "
    "that is mounted read-only. SurfSifter only reads from it, but another program "
    "can change its files, and the operating system can update access times when "
    "files and folders are read. Prefer a read-only mount or a write-protected copy. "
    "The folder can be added as it is; this is recorded in the case audit log."
)


def _resolved(path: Path) -> Path:
    try:
        return path.resolve()
    except (OSError, RuntimeError):
        return Path(os.path.abspath(path))


def _same_folder(first: Path, second: Path) -> bool:
    """
    True if both paths are the same folder.

    Compared by the identity of the folder, not by the text of the path: a
    file system that ignores the case of letters and a second mount of the
    same folder give two paths for one folder.
    """
    if first == second:
        return True
    try:
        return os.path.samefile(first, second)
    except (OSError, ValueError):
        return False


def folder_problem(folder_text: str, case_folder: Optional[Path]) -> Optional[str]:
    """
    Why the folder cannot be added as evidence, or None if it can.

    Refused: no folder, a folder that cannot be read, the case folder or a
    folder that holds it, and the case's ``evidences`` and ``logs`` folders
    with what is in them. A walk of one of these would list what the
    application writes.
    """
    text = (folder_text or "").strip()
    if not text:
        return "Choose the folder to add."
    folder = Path(text).expanduser()
    if not folder.is_absolute():
        return "Give the full path of the folder."
    try:
        if not folder.is_dir():
            return "This is not a folder, or it cannot be reached."
    except OSError:
        return "This folder cannot be reached."
    try:
        with os.scandir(folder):
            pass
    except OSError as exc:
        return f"This folder cannot be read ({type(exc).__name__})."

    if case_folder is None:
        return None
    resolved = _resolved(folder)
    case_resolved = _resolved(Path(case_folder))
    if _same_folder(resolved, case_resolved):
        return "This is the case folder. It cannot be evidence of its own case."
    if any(_same_folder(resolved, parent) for parent in case_resolved.parents):
        return "This folder holds the case folder. Evidence must not contain the case."
    for name in ("evidences", "logs"):
        own = case_resolved / name
        if any(_same_folder(candidate, own) for candidate in (resolved, *resolved.parents)):
            return f"This folder is inside the case's {name} folder, which the application writes to."
    return None


def label_problem(label_text: str, existing_labels: Iterable[str]) -> Optional[str]:
    """
    Why the evidence name cannot be used, or None if it can.

    The name is turned into the name of the evidence's folder in the case
    (letters, digits and dashes). Two evidences whose names give the same
    folder name would share one database, and some names cannot be a folder
    name on Windows.
    """
    label = (label_text or "").strip()
    if not label:
        return "Give the evidence a name."
    if len(label) > MAX_LABEL_LENGTH:
        return f"The evidence name is longer than {MAX_LABEL_LENGTH} characters."
    if not label.isprintable():
        return "The evidence name has a character that cannot be shown (for example a line break)."
    try:
        slug = slugify_label(label, 0)
    except ValueError:
        return "The evidence name needs at least one letter or digit (a-z, 0-9)."
    if slug in _RESERVED_NAMES:
        return f"The evidence name cannot be {slug.upper()}: Windows reserves this name."
    for existing in existing_labels:
        try:
            if slugify_label(existing, 0) == slug:
                return "The case already has an evidence with this name. Give this one another name."
        except ValueError:
            continue
    return None


def _on_read_only_file_system(folder: Path) -> Optional[bool]:
    """
    True if the file system that holds the folder is mounted read-only,
    None if the operating system does not say.

    Asked of the folder itself: a file system that is mounted below it can
    differ.
    """
    try:
        if sys.platform == "win32":
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            volume = ctypes.create_unicode_buffer(1024)
            if not kernel32.GetVolumePathNameW(str(folder), volume, len(volume)):
                return None
            flags = wintypes.DWORD(0)
            if not kernel32.GetVolumeInformationW(
                volume.value, None, 0, None, None, ctypes.byref(flags), None, 0
            ):
                return None
            return bool(flags.value & 0x00080000)  # FILE_READ_ONLY_VOLUME
        return bool(os.statvfs(folder).f_flag & os.ST_RDONLY)
    except Exception:
        return None


def is_writable(folder: Path) -> Optional[bool]:
    """
    Whether the folder could be written to; nothing is written to find out.

    - False: the file system that holds the folder is mounted read-only.
    - True: it is not, and the operating system says that the current user
      may write to the folder. Not on Windows, where that question says
      nothing about a folder.
    - None: not known. The file system is not read-only, but the user may
      not write to the top folder (another user or program still can), or
      the operating system gave no answer.
    """
    read_only = _on_read_only_file_system(folder)
    if read_only is True:
        return False
    if sys.platform == "win32":
        return None
    try:
        return True if os.access(folder, os.W_OK) else None
    except (OSError, ValueError):
        return None


class AddFolderEvidenceDialog(QDialog):
    """Form for adding a folder as evidence."""

    def __init__(
        self,
        case_folder: Optional[Path],
        existing_labels: Iterable[str],
        parent: Optional[QWidget] = None,
        start_dir: Optional[Path] = None,
    ) -> None:
        """
        Args:
            case_folder: Folder of the open case (refused as evidence)
            existing_labels: Names of the evidences the case has
            parent: Parent widget
            start_dir: Where Browse opens (default: the case folder)
        """
        super().__init__(parent)
        self._case_folder = Path(case_folder) if case_folder is not None else None
        self._existing_labels = [label for label in existing_labels if label]
        self._start_dir = start_dir or self._case_folder
        self._label_edited = False
        self._writable: Optional[bool] = None

        self.setWindowTitle("Add Folder")
        self._setup_ui()
        self._validate()
        limit_to_screen(self, 640, 430)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self)

        intro = QLabel(
            "Add a folder as evidence, for example a mounted image or a logical copy. "
            "An E01 image is added with Add Evidence."
        )
        intro.setWordWrap(True)
        layout.addWidget(intro)

        form = QFormLayout()

        folder_row = QHBoxLayout()
        self.folder_edit = QLineEdit()
        self.folder_edit.setPlaceholderText("Full path of the folder")
        self.folder_edit.textChanged.connect(self._on_folder_changed)
        self.browse_button = QPushButton("Browse...")
        self.browse_button.clicked.connect(self._browse)
        folder_row.addWidget(self.folder_edit, 1)
        folder_row.addWidget(self.browse_button)
        form.addRow("Folder:", folder_row)

        self.label_edit = QLineEdit()
        self.label_edit.setMaxLength(MAX_LABEL_LENGTH)
        self.label_edit.setPlaceholderText("Name of the evidence in the case")
        self.label_edit.textEdited.connect(self._on_label_edited)
        self.label_edit.textChanged.connect(self._validate)
        form.addRow("Evidence name:", self.label_edit)

        layout.addLayout(form)

        self.file_times_check = QCheckBox(FILE_TIMES_TEXT)
        self.file_times_check.setChecked(False)
        layout.addWidget(self.file_times_check)

        times_hint = QLabel(FILE_TIMES_HINT)
        times_hint.setWordWrap(True)
        times_hint.setStyleSheet("color: gray;")
        layout.addWidget(times_hint)

        limits = QLabel(LIMITS_TEXT)
        limits.setWordWrap(True)
        layout.addWidget(limits)

        # The texts below can hold nothing from the folder, but stay plain text
        self.writable_label = QLabel(WRITABLE_TEXT)
        self.writable_label.setTextFormat(Qt.PlainText)
        self.writable_label.setWordWrap(True)
        self.writable_label.setStyleSheet(
            "color: #d97000; padding: 8px; background: #fff8e6; border-radius: 4px;"
        )
        self.writable_label.setVisible(False)
        layout.addWidget(self.writable_label)

        self.problem_label = QLabel("")
        self.problem_label.setTextFormat(Qt.PlainText)
        self.problem_label.setWordWrap(True)
        self.problem_label.setStyleSheet("color: #b00020;")
        layout.addWidget(self.problem_label)

        layout.addStretch()

        self.button_box = QDialogButtonBox()
        self.add_button = self.button_box.addButton("Add Folder", QDialogButtonBox.AcceptRole)
        self.cancel_button = self.button_box.addButton(QDialogButtonBox.Cancel)
        self.button_box.accepted.connect(self._accept_if_valid)
        self.button_box.rejected.connect(self.reject)
        self.layout().addWidget(self.button_box)

    # Events ---------------------------------------------------------------

    def _browse(self) -> None:
        current = self.folder_edit.text().strip()
        start = current or (str(self._start_dir) if self._start_dir else "")
        chosen = QFileDialog.getExistingDirectory(
            self,
            "Select the folder to add as evidence",
            start,
            QFileDialog.ShowDirsOnly | QFileDialog.DontResolveSymlinks,
        )
        if chosen:
            self.folder_edit.setText(chosen)

    def _on_label_edited(self, _text: str) -> None:
        self._label_edited = True

    def _on_folder_changed(self, text: str) -> None:
        if not self._label_edited:
            # Path() drops a trailing separator; the name of a root is empty
            self.label_edit.setText(Path(text.strip()).name[:MAX_LABEL_LENGTH] if text.strip() else "")
        self._validate()

    def _validate(self, *_args) -> bool:
        problem = folder_problem(self.folder_edit.text(), self._case_folder)
        folder_ok = problem is None
        if folder_ok:
            problem = label_problem(self.label_edit.text(), self._existing_labels)

        self._writable = is_writable(self._folder()) if folder_ok else None
        self.writable_label.setText(WRITABLE_TEXT if self._writable else WRITABLE_UNKNOWN_TEXT)
        self.writable_label.setVisible(folder_ok and self._writable is not False)

        # Nothing is chosen yet: no error text, the button says enough
        untouched = not self.folder_edit.text().strip()
        self.problem_label.setText("" if problem is None or untouched else problem)
        self.add_button.setEnabled(problem is None)
        return problem is None

    def _accept_if_valid(self) -> None:
        # The folder can have changed since the last key press
        if self._validate():
            self.accept()

    # Result ---------------------------------------------------------------

    def _folder(self) -> Path:
        return Path(os.path.abspath(Path(self.folder_edit.text().strip()).expanduser()))

    def folder_path(self) -> Path:
        """The folder to add (absolute; a link in the path is kept as given)."""
        return self._folder()

    def resolved_folder(self) -> Path:
        """
        The folder with every link in its path resolved, as
        ``MountedFS.resolved_mount_point()`` gives it for a later run.
        """
        return Path(resolved_folder_path(self._folder()))

    def evidence_label(self) -> str:
        """The evidence name."""
        return self.label_edit.text().strip()

    def store_file_times(self) -> bool:
        """True if the file times of the folder are to be stored in the file list."""
        return self.file_times_check.isChecked()

    def writable(self) -> Optional[bool]:
        """
        Whether the folder could be written to when the form was accepted:
        True, False (read-only file system) or None (not known).
        """
        return self._writable
