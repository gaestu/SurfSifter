"""
A progress dialog that shows a cancel on its way (issue #177).

``QProgressDialog`` connects its ``canceled()`` signal to ``cancel()``, which
hides the dialog at once, while the worker still runs until it reaches its
next cancellation check. For **Run All** and the case-wide run the dialog
stays open after **Cancel** instead: its button says ``Cancelling...`` and
cannot be pressed again, and the caller closes the dialog when the worker
has ended. Closing the dialog's window (its close button in the title bar,
Alt+F4) asks for the cancel too and leaves the dialog open; the caller's
own ``close()`` still closes it.

Usage:
    dialog = QProgressDialog(...)
    keep_open_after_cancel(dialog)
    dialog.canceled.connect(on_cancel)   # calls worker.cancel() and
                                         # show_cancel_pending(dialog, text)
"""
from __future__ import annotations

from PySide6.QtCore import SIGNAL, SLOT, QEvent, QObject
from PySide6.QtWidgets import QProgressDialog, QPushButton

from app.common.gui_text import plain_text
from core.logging import get_logger

LOGGER = get_logger("app.common.progress_cancel")

CANCELLING_BUTTON_TEXT = "Cancelling..."


class _CloseAsksForCancel(QObject):
    """
    Event filter: a close of the dialog's window by the user (a spontaneous
    close event) sends ``canceled()`` and leaves the dialog open.
    """

    def __init__(self, dialog: QProgressDialog) -> None:
        super().__init__(dialog)
        self._dialog = dialog

    def eventFilter(self, watched, event) -> bool:  # noqa: N802 (Qt name)
        # Installed on the dialog only
        if event.type() == QEvent.Type.Close and event.spontaneous():
            event.ignore()
            self._dialog.canceled.emit()
            return True
        return False


def keep_open_after_cancel(dialog: QProgressDialog) -> None:
    """
    Make **Cancel**, and a close of the dialog's window by the user, leave
    the dialog open: the caller closes it.

    If Qt does not let the built-in connection be removed, a warning goes
    to ``processing.log`` and the dialog hides on **Cancel** as it did
    before.
    """
    if not QObject.disconnect(dialog, SIGNAL("canceled()"), dialog, SLOT("cancel()")):
        LOGGER.warning(
            "Could not remove the connection of canceled() to cancel() of the progress "
            "dialog %r: it hides on Cancel",
            dialog.windowTitle(),
        )
        return
    close_filter = _CloseAsksForCancel(dialog)
    dialog.installEventFilter(close_filter)


def show_cancel_pending(dialog: QProgressDialog, text: str) -> None:
    """
    Show that a cancel is on its way.

    The button says ``Cancelling...`` and is disabled, the label says
    ``text``. The dialog no longer resets or closes when its value reaches
    the maximum.
    """
    dialog.setAutoReset(False)
    dialog.setAutoClose(False)
    for button in dialog.findChildren(QPushButton):
        button.setEnabled(False)
        button.setText(CANCELLING_BUTTON_TEXT)
    dialog.setLabelText(plain_text(text))
