"""
Relink Image dialog (#41): choose an evidence and its image in a new place.

The dialog only chooses. The main window checks the selected image in the
background (``app.services.relink_image_worker``) and stores the new path
only after a check that passed. Folder evidences are not listed: their
contents cannot be checked by a hash.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional

from PySide6.QtWidgets import (
    QButtonGroup,
    QDialog,
    QDialogButtonBox,
    QFileDialog,
    QGroupBox,
    QHBoxLayout,
    QLineEdit,
    QPushButton,
    QRadioButton,
    QVBoxLayout,
    QWidget,
)

from app.common.gui_text import PlainLabel, shown_text
from app.common.screen_fit import limit_to_screen
from app.common.widgets import add_dialog_body
from app.services.evidence_access import is_image_evidence
from core.ewf_identity import RelinkCheck

#: Characters of a value shown in the result (the logs keep the whole value)
RESULT_VALUE_LIMIT = 300

def _found_text(source: str) -> str:
    try:
        return "found" if Path(source).is_file() else "not found"
    except OSError as exc:
        return f"cannot be checked: {exc}"


class RelinkImageDialog(QDialog):
    """Choose the evidence and the image in its new place."""

    def __init__(
        self,
        evidences: Iterable[Dict[str, Any]],
        *,
        start_folder: Optional[Path] = None,
        parent: Optional[QWidget] = None,
    ) -> None:
        """
        Args:
            evidences: Evidence rows of the case (id, label, source_path)
            start_folder: Folder the file dialog opens in when the stored
                path of the evidence is gone (the case folder)
            parent: Parent widget
        """
        super().__init__(parent)
        all_evidences = list(evidences)
        self.evidences: List[Dict[str, Any]] = [e for e in all_evidences if is_image_evidence(e)]
        self.folder_count = len(all_evidences) - len(self.evidences)
        self._start_folder = start_folder
        self._image_path: Optional[Path] = None
        self.radio_buttons: Dict[int, QRadioButton] = {}

        self.setWindowTitle("Relink Image")
        self._setup_ui()
        limit_to_screen(self, max(560, self.sizeHint().width()), 520)

    def _setup_ui(self) -> None:
        layout = add_dialog_body(self)

        intro = PlainLabel(
            "Point an evidence at its image after the image or the case was moved. "
            "The selected image is checked first: what the case recorded about the image "
            "is compared with it, and all its media data are read to compute MD5 and SHA-1, "
            "which are compared with the hashes stored in the image. Reading a large image "
            "takes long. The path is changed only if no compared value differs."
        )
        intro.setWordWrap(True)
        layout.addWidget(intro)

        group = QGroupBox("Evidence")
        group_layout = QVBoxLayout(group)
        self.radio_group = QButtonGroup(self)
        if not self.evidences:
            empty = PlainLabel("The case has no image evidence.")
            empty.setStyleSheet("color: gray; font-style: italic;")
            group_layout.addWidget(empty)
        for evidence in self.evidences:
            evidence_id = int(evidence["id"])
            source = evidence.get("source_path") or ""
            radio = QRadioButton(shown_text(
                f"{evidence.get('label') or f'Evidence {evidence_id:d}'}\n"
                f"    Image: {source} ({_found_text(source)})",
                several_lines=True,
            ))
            radio.setProperty("evidence_id", evidence_id)
            self.radio_group.addButton(radio, evidence_id)
            self.radio_buttons[evidence_id] = radio
            group_layout.addWidget(radio)
        self.radio_group.buttonClicked.connect(lambda _button: self._update_button())
        if self.folder_count:
            folders = PlainLabel(
                f"{self.folder_count:d} folder evidence(s) not listed: a folder cannot be checked by a hash."
            )
            folders.setWordWrap(True)
            folders.setStyleSheet("color: gray;")
            group_layout.addWidget(folders)
        layout.addWidget(group)

        image_group = QGroupBox("Image in its new place (first segment, .E01)")
        image_layout = QHBoxLayout(image_group)
        self.image_edit = QLineEdit()
        self.image_edit.setReadOnly(True)
        self.image_edit.setPlaceholderText("No image selected")
        image_layout.addWidget(self.image_edit, 1)
        self.browse_button = QPushButton("Browse…")
        self.browse_button.clicked.connect(self._browse)
        image_layout.addWidget(self.browse_button)
        layout.addWidget(image_group)

        self.button_box = QDialogButtonBox()
        self.relink_button = self.button_box.addButton("Check and Relink", QDialogButtonBox.AcceptRole)
        self.button_box.addButton(QDialogButtonBox.Cancel)
        self.button_box.accepted.connect(self.accept)
        self.button_box.rejected.connect(self.reject)
        self.layout().addWidget(self.button_box)
        self._update_button()

    def _browse(self) -> None:
        folder = self._start_folder
        evidence = self.selected_evidence()
        if evidence is not None:
            try:
                stored_folder = Path(evidence.get("source_path") or "").parent
                if stored_folder.is_dir():
                    folder = stored_folder
            except OSError:
                pass
        path, _ = QFileDialog.getOpenFileName(
            self,
            "Select the First Segment of the Image",
            str(folder) if folder else "",
            "EWF Images (*.E01 *.e01);;All files (*)",
        )
        if path:
            self.set_image_path(Path(path))

    def set_image_path(self, path: Path) -> None:
        """Set the selected image (also used by tests)."""
        self._image_path = path
        self.image_edit.setText(shown_text(str(path)))
        self._update_button()

    def _update_button(self) -> None:
        self.relink_button.setEnabled(self.selected_evidence() is not None and self._image_path is not None)

    def selected_evidence(self) -> Optional[Dict[str, Any]]:
        """The chosen evidence row, or None."""
        evidence_id = self.radio_group.checkedId()
        return next((e for e in self.evidences if int(e["id"]) == evidence_id), None)

    def selected_image(self) -> Optional[Path]:
        """The selected image (its first segment), or None."""
        return self._image_path


def relink_result_text(check: RelinkCheck) -> str:
    """The result of a check as text for a message box: one line per value.

    A value can come from the image (a partition name, a header value): it
    is cut after ``RESULT_VALUE_LIMIT`` characters, and a line feed or other
    such character in it is shown as a mark, so that it cannot start a line
    that looks like a result of its own.
    """
    def shown(comparison) -> str:
        return f"• {shown_text(comparison.line(RESULT_VALUE_LIMIT))}"

    lines: List[str] = []
    if check.differences:
        lines.append("Differs:")
        lines.extend(shown(c) for c in check.differences)
        lines.append("")
    if check.matches:
        lines.append("Same:")
        lines.extend(shown(c) for c in check.matches)
        lines.append("")
    if check.not_compared:
        lines.append("Not compared:")
        lines.extend(shown(c) for c in check.not_compared)
    return "\n".join(lines).rstrip()
