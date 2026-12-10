"""
Evidence Name dialog - the name of an image that cannot keep its own (issue #157).

An image is named after its file (``suspect.E01`` gives ``suspect``). The
name gives the folder of the evidence in the case, so two evidences cannot
have names that give one folder (``evidence_with_same_slug``). When the name
of the image is taken, when the image is already an evidence of the case,
or when its file name has no letter or digit (``___.E01``, ``диск.E01``) and
so names no folder, Add Evidence asks for a name with this dialog. It
proposes a free name (``suspect_2``), or shows a file name without a letter
or digit as it is; the investigator can change it, and a name the case
cannot take is refused with the reason (``label_problem``, as in the Add
Folder form).

The dialog changes nothing. The caller reads the name with
``evidence_label()`` after ``exec()`` returned ``Accepted``.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Iterable, Optional

from PySide6.QtWidgets import (
    QDialog,
    QDialogButtonBox,
    QFormLayout,
    QLineEdit,
    QWidget,
)

from app.common.dialogs.add_folder_evidence import MAX_LABEL_LENGTH, label_problem
from app.common.gui_text import PlainLabel, shown_text
from app.common.screen_fit import limit_to_screen
from app.common.widgets import add_dialog_body
from core.database import evidence_label_slug

__all__ = [
    "EvidenceNameDialog",
    "is_same_image",
]


def is_same_image(first: Path, second: Path) -> bool:
    """
    True if both paths are the same image file.

    The same path text, or the same file reached by another path (a link, a
    second mount, letters in another case on a file system that ignores
    case).
    """
    if os.path.normcase(os.path.abspath(first)) == os.path.normcase(os.path.abspath(second)):
        return True
    try:
        return os.path.samefile(first, second)
    except (OSError, ValueError):
        return False


class EvidenceNameDialog(QDialog):
    """Asks for the evidence name of an image that cannot keep its own name."""

    def __init__(
        self,
        image_path: Path,
        proposed_label: str,
        existing_labels: Iterable[str],
        *,
        taken_by: Optional[str] = None,
        same_image_as: Optional[str] = None,
        no_slug: bool = False,
        parent: Optional[QWidget] = None,
    ) -> None:
        """
        Args:
            image_path: The image that is added
            proposed_label: The name shown first (a free one)
            existing_labels: Names of the evidences the case has
            taken_by: The evidence of the case whose name gives the same
                folder as the name of the image
            same_image_as: The evidence of the case that is this image
            no_slug: The file name of the image has no letter or digit
                (a-z, 0-9), so it cannot name a folder
            parent: Parent widget

        The message names the first that holds: the same image, a file name
        without a letter or digit, the name taken by another evidence.
        """
        super().__init__(parent)
        self._existing_labels = [label for label in existing_labels if label]
        self.setWindowTitle("Evidence Name")

        layout = add_dialog_body(self)

        if same_image_as is not None:
            message = (
                f'This image is already an evidence of the case, named "{same_image_as}". '
                "Add it again as another evidence, under another name?"
            )
        elif no_slug:
            message = (
                "The file name of this image has no letter or digit (a-z, 0-9), so it cannot "
                "name the folder of the evidence. Give the evidence a name."
            )
        else:
            taken = taken_by or ""
            folder = evidence_label_slug(taken) or ""
            message = (
                f'The case already has an evidence named "{taken}", which uses the same '
                f"evidence folder (evidences/{folder}). Each evidence needs a folder of its own "
                "for its database and the output of the extractors. "
                "Give this image another name."
            )
        self.message_label = PlainLabel(message)
        self.message_label.setWordWrap(True)
        layout.addWidget(self.message_label)

        form = QFormLayout()
        # A field, not a label: a long path scrolls instead of widening the dialog
        self.image_edit = QLineEdit(shown_text(str(image_path)))
        self.image_edit.setReadOnly(True)
        self.image_edit.setCursorPosition(0)
        form.addRow("Image:", self.image_edit)

        self.label_edit = QLineEdit()
        self.label_edit.setMaxLength(MAX_LABEL_LENGTH)
        self.label_edit.setText(proposed_label)
        self.label_edit.selectAll()
        self.label_edit.textChanged.connect(self._validate)
        form.addRow("Evidence name:", self.label_edit)
        layout.addLayout(form)

        self.problem_label = PlainLabel("")
        self.problem_label.setWordWrap(True)
        self.problem_label.setStyleSheet("color: #b00020;")
        layout.addWidget(self.problem_label)

        layout.addStretch()

        self.button_box = QDialogButtonBox()
        self.add_button = self.button_box.addButton("Add Image", QDialogButtonBox.AcceptRole)
        self.cancel_button = self.button_box.addButton(QDialogButtonBox.Cancel)
        self.button_box.accepted.connect(self._accept_if_valid)
        self.button_box.rejected.connect(self.reject)
        self.layout().addWidget(self.button_box)

        self._validate()
        self.label_edit.setFocus()
        limit_to_screen(self, 560, 260)

    def _validate(self, *_args) -> bool:
        problem = label_problem(self.label_edit.text(), self._existing_labels)
        self.problem_label.setText(problem or "")
        self.add_button.setEnabled(problem is None)
        return problem is None

    def _accept_if_valid(self) -> None:
        if self._validate():
            self.accept()

    def evidence_label(self) -> str:
        """The evidence name, without spaces at its ends (as in the Add Folder form)."""
        return self.label_edit.text().strip()
