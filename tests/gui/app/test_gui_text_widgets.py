"""The widgets of the rule "text in the user interface is plain text" show markup as text."""
from __future__ import annotations

import pytest
from PySide6.QtCore import QPoint, Qt, QUrl
from PySide6.QtGui import QImage
from PySide6.QtWidgets import QApplication, QLabel, QMessageBox, QTextEdit, QToolTip, QWidget

from app.common.gui_text import PlainLabel, PlainMessageBox, RichLabel, markup, plain_text

from tests.fixtures.markup_text import MARKUP_TEXT, label_shows

pytestmark = pytest.mark.gui_offscreen

IMAGE_HEIGHT = 300


@pytest.fixture
def image_text(tmp_path) -> str:
    """A text that names a tall picture: a label that renders it is taller than the picture."""
    path = tmp_path / "tall.png"
    image = QImage(20, IMAGE_HEIGHT, QImage.Format_RGB32)
    image.fill(0xFF0000)
    assert image.save(str(path))
    return f'name <img src="{QUrl.fromLocalFile(str(path)).toString()}"> end'


def test_the_label_of_qt_renders_the_picture_a_text_names(qapp, image_text):
    """What the rule is for; if this fails, the other tests of this file prove nothing."""
    assert QLabel(image_text).sizeHint().height() >= IMAGE_HEIGHT


class TestPlainLabel:
    def test_it_shows_markup_as_text(self, qapp, image_text):
        label = PlainLabel(image_text)

        assert label.textFormat() == Qt.PlainText
        assert label.text() == image_text
        assert label.sizeHint().height() < IMAGE_HEIGHT

    def test_a_text_set_later_is_plain_too(self, qapp, image_text):
        label = PlainLabel("Loading...")

        label.setText(image_text)

        assert label.sizeHint().height() < IMAGE_HEIGHT

    def test_it_takes_the_arguments_of_a_label(self, qapp):
        parent = QWidget()

        assert PlainLabel().text() == ""
        assert PlainLabel(parent).parent() is parent
        assert PlainLabel("a", parent).parent() is parent
        assert PlainLabel("a", parent).text() == "a"
        assert PlainLabel(text="a").text() == "a"
        assert PlainLabel("a", wordWrap=True).wordWrap()
        assert all(PlainLabel(*args).textFormat() == Qt.PlainText for args in [(), (parent,), ("a",), ("a", parent)])

    def test_it_is_a_label(self, qapp):
        parent = QWidget()
        label = PlainLabel("a", parent)

        assert parent.findChildren(QLabel) == [label]

    def test_it_cannot_be_switched_to_rich_text(self, qapp):
        label = PlainLabel("a")

        with pytest.raises(ValueError):
            label.setTextFormat(Qt.RichText)
        with pytest.raises(ValueError):
            label.setTextFormat(Qt.AutoText)
        label.setTextFormat(Qt.PlainText)
        assert label.textFormat() == Qt.PlainText


class TestRichLabel:
    def test_it_renders_the_template_and_shows_a_value_as_text(self, qapp, image_text):
        label = RichLabel(markup("<b>{}</b>", image_text))

        assert label.textFormat() == Qt.RichText
        assert label_shows(label) == image_text
        assert label.sizeHint().height() < IMAGE_HEIGHT

    def test_it_takes_only_text_made_by_markup(self, qapp):
        with pytest.raises(TypeError):
            RichLabel("<b>name</b>")
        label = RichLabel()
        with pytest.raises(TypeError):
            label.setText(f"<b>{MARKUP_TEXT}</b>")

        label.setText(markup("<i>{}</i>", MARKUP_TEXT))
        assert label_shows(label) == MARKUP_TEXT

    def test_it_cannot_be_switched_to_another_format(self, qapp):
        with pytest.raises(ValueError):
            RichLabel().setTextFormat(Qt.AutoText)

    def test_it_takes_a_parent(self, qapp):
        parent = QWidget()

        assert RichLabel(markup("<b>a</b>"), parent).parent() is parent


class TestPlainMessageBox:
    def test_text_and_informative_text_are_plain(self, qapp, image_text):
        box = PlainMessageBox(QMessageBox.Warning, "Title", image_text, QMessageBox.Ok)
        box.setInformativeText(image_text)

        labels = [label for label in box.findChildren(QLabel) if label.text() == image_text]

        assert box.textFormat() == Qt.PlainText
        assert len(labels) == 2
        assert all(label.textFormat() == Qt.PlainText for label in labels)
        assert all(label.sizeHint().height() < IMAGE_HEIGHT for label in labels)

    def test_a_text_set_later_is_plain_too(self, qapp, image_text):
        box = PlainMessageBox()

        box.setText(image_text)

        assert box.findChild(QLabel, "qt_msgbox_label").sizeHint().height() < IMAGE_HEIGHT

    def test_it_cannot_be_switched_to_rich_text(self, qapp):
        with pytest.raises(ValueError):
            PlainMessageBox().setTextFormat(Qt.RichText)


class TestPlainTextWhereQtGuesses:
    def tip_labels(self):
        return [w for w in QApplication.topLevelWidgets() if w.metaObject().className() == "QTipLabel" and w.isVisible()]

    def test_a_tooltip_shows_the_text(self, qapp, image_text):
        QToolTip.showText(QPoint(10, 10), image_text)
        qapp.processEvents()
        rendered = [tip.sizeHint().height() for tip in self.tip_labels()]
        QToolTip.showText(QPoint(10, 10), plain_text(image_text))
        qapp.processEvents()
        plain = [(tip.sizeHint().height(), label_shows(tip)) for tip in self.tip_labels()]
        QToolTip.hideText()

        assert rendered and rendered[0] >= IMAGE_HEIGHT  # the tooltip of Qt renders the picture
        assert plain and plain[0][0] < IMAGE_HEIGHT
        assert plain[0][1] == image_text

    def test_a_static_message_box_text_shows_the_text(self, qapp, image_text):
        # The box of Qt on purpose: the static functions build one like it, and its label guesses the format
        box = QMessageBox(QMessageBox.Warning, "Title", plain_text(image_text))
        label = box.findChild(QLabel, "qt_msgbox_label")

        assert label.sizeHint().height() < IMAGE_HEIGHT
        assert label_shows(label) == image_text

    def test_a_line_appended_to_a_text_box_shows_the_text(self, qapp, image_text):
        box = QTextEdit()

        box.append(plain_text("12:00:01 started"))
        box.append(plain_text(f"12:00:02 {image_text}"))
        box.append(plain_text("two\nlines <b>"))

        assert "<img" not in box.toHtml()
        assert box.toPlainText() == f"12:00:01 started\n12:00:02 {image_text}\ntwo\nlines <b>"

    def test_the_text_box_of_qt_renders_an_appended_line(self, qapp, image_text):
        """What plain_text() is for in a log panel."""
        box = QTextEdit()

        box.append(f"12:00:02 {image_text}")

        assert "<img" in box.toHtml()
