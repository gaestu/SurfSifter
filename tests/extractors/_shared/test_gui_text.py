"""The text functions of the rule "text in the user interface is plain text"."""
from __future__ import annotations

import pytest
from PySide6 import QtGui
from PySide6.QtCore import Qt
from PySide6.QtGui import QTextDocument

from extractors._shared.gui_text import Markup, markup, plain_text, plain_tooltips

from tests.fixtures.markup_text import MARKUP_TEXT, MARKUP_TEXTS

ORDINARY_TEXTS = [
    "",
    "report.pdf",
    "C:\\Users\\alice\\AppData\\Local",
    "https://example.org/search?q=a&b=c",
    "Tom & Jerry",
    "a > b",
    "50 %",
    "first line\nsecond line",
    "Größe: 3 Dateien",
]


def rendered(text: str) -> str:
    document = QTextDocument()
    document.setHtml(text)
    return document.toPlainText()


class TestPlainText:
    @pytest.mark.parametrize("text", ORDINARY_TEXTS)
    def test_a_text_that_qt_reads_as_plain_text_is_not_changed(self, text):
        assert not QtGui.Qt.mightBeRichText(text)
        assert plain_text(text) == text

    @pytest.mark.parametrize("text", MARKUP_TEXTS)
    def test_a_text_that_qt_would_read_as_markup_is_shown_as_it_is(self, text):
        assert QtGui.Qt.mightBeRichText(text) or "\n" in text

        result = plain_text(text)

        assert QtGui.Qt.mightBeRichText(result)
        assert rendered(result) == text

    @pytest.mark.parametrize(
        "text",
        ["a < b", "x <y", "<", "Error:\n<b>second line</b>", "  <b>after spaces</b>", "<?xml version='1.0'?><b>x</b>"],
    )
    def test_every_text_with_a_tag_start_is_shown_as_it_is(self, text):
        assert rendered(plain_text(text)) == text

    def test_line_breaks_and_runs_of_spaces_are_kept(self):
        text = "two  spaces\n\tand a tab <b>"

        assert rendered(plain_text(text)) == text

    def test_no_text_is_taken_for_markup_after_it(self):
        # The guess of Qt is made on the result: it must never be plain text that Qt reads as rich
        for text in ORDINARY_TEXTS + MARKUP_TEXTS:
            result = plain_text(text)
            assert result == text or result.startswith("<qt>")

    def test_markup_is_returned_as_text_that_qt_reads_as_rich_text(self):
        with_tag = plain_text(markup("<b>{}</b>", "a<b"))
        without_tag = plain_text(markup("{} and {}", "Tom & Jerry's", "x"))

        assert isinstance(with_tag, Markup) and isinstance(without_tag, Markup)
        assert QtGui.Qt.mightBeRichText(with_tag) and QtGui.Qt.mightBeRichText(without_tag)
        assert rendered(with_tag) == "a<b"
        assert rendered(without_tag) == "Tom & Jerry's and x"

    def test_markup_without_a_tag_would_be_read_as_plain_text(self):
        """What the step above is for."""
        assert not QtGui.Qt.mightBeRichText(markup("{}", "Tom & Jerry's"))

    def test_markup_is_wrapped_once(self):
        once = plain_text(markup("<i>{}</i>", "x"))

        assert plain_text(once) == once

    def test_other_values_are_shown_as_their_text(self):
        assert plain_text(None) == ""
        assert plain_text(42) == "42"
        assert plain_text(ValueError("<b>bad</b>")).startswith("<qt>")


class TestMarkup:
    def test_the_template_keeps_its_markup_and_a_value_is_escaped(self):
        result = markup("<b>{}</b> ({} sites)", MARKUP_TEXT, 3)

        assert isinstance(result, Markup)
        assert rendered(result) == f"{MARKUP_TEXT} (3 sites)"
        assert "<img" not in result and "<span" not in result

    def test_a_named_value_is_escaped(self):
        assert markup("<i>{name}</i>", name="<b>x</b>") == "<i>&lt;b&gt;x&lt;/b&gt;</i>"

    def test_a_value_inside_an_attribute_cannot_end_the_attribute(self):
        result = markup('<a href="{}">{}</a>', 'x" style="color:red', "x' y")

        assert result == '<a href="x&quot; style=&quot;color:red">x&#x27; y</a>'

    def test_a_value_made_by_markup_is_put_in_unchanged(self):
        inner = markup("<code>{}</code>", "a<b")

        assert markup("<b>Path:</b> {}", inner) == "<b>Path:</b> <code>a&lt;b</code>"

    def test_join_escapes_a_part_that_is_no_markup(self):
        result = markup("<br>").join([markup("<b>{}</b>", "a"), "<i>b</i>", 7])

        assert isinstance(result, Markup)
        assert result == "<b>a</b><br>&lt;i&gt;b&lt;/i&gt;<br>7"

    def test_a_template_without_values_is_the_markup_it_is(self):
        assert markup("<h3>Extract &amp; Ingest</h3>") == "<h3>Extract &amp; Ingest</h3>"

    def test_a_brace_in_a_value_is_no_place_of_the_template(self):
        assert markup("<b>{}</b>", "{0} {name}") == "<b>{0} {name}</b>"


class Model:
    def __init__(self, value):
        self.value = value

    @plain_tooltips
    def data(self, index, role=Qt.DisplayRole):
        return self.value

    @plain_tooltips
    def headerData(self, section, orientation, role=Qt.DisplayRole):  # noqa: N802 (Qt name)
        return self.value


class TestPlainTooltips:
    def test_the_tooltip_of_a_model_is_shown_as_it_is(self):
        result = Model(MARKUP_TEXT).data(object(), Qt.ToolTipRole)

        assert rendered(result) == MARKUP_TEXT

    def test_the_role_as_a_number_is_a_role_too(self):
        # A view calls data() with the role as an int
        assert rendered(Model(MARKUP_TEXT).data(object(), int(Qt.ToolTipRole.value))) == MARKUP_TEXT

    def test_the_role_by_name_is_a_role_too(self):
        assert rendered(Model(MARKUP_TEXT).data(object(), role=Qt.ToolTipRole)) == MARKUP_TEXT

    @pytest.mark.parametrize("role", [Qt.DisplayRole, Qt.EditRole, Qt.UserRole])
    def test_the_text_of_another_role_is_not_changed(self, role):
        assert Model(MARKUP_TEXT).data(object(), role) == MARKUP_TEXT

    def test_without_a_role_the_text_is_not_changed(self):
        assert Model(MARKUP_TEXT).data(object()) == MARKUP_TEXT

    def test_the_tooltip_of_a_header_is_shown_as_it_is(self):
        result = Model(MARKUP_TEXT).headerData(0, Qt.Horizontal, Qt.ToolTipRole)

        assert rendered(result) == MARKUP_TEXT

    def test_markup_on_purpose_is_shown_as_rich_text(self):
        result = Model(markup("<b>{}</b>", "Tom & Jerry's")).data(object(), Qt.ToolTipRole)

        assert QtGui.Qt.mightBeRichText(result)
        assert rendered(result) == "Tom & Jerry's"

    def test_markup_without_a_tag_is_shown_as_rich_text_too(self):
        # Qt would take "Tom &amp; Jerry" for plain text and show the entity
        result = Model(markup("{}", "Tom & Jerry's")).data(object(), Qt.ToolTipRole)

        assert QtGui.Qt.mightBeRichText(result)
        assert rendered(result) == "Tom & Jerry's"

    @pytest.mark.parametrize("value", [None, 5, 2.5, ("a", "b")])
    def test_a_value_that_is_no_text_is_not_changed(self, value):
        assert Model(value).data(object(), Qt.ToolTipRole) == value

    def test_the_method_keeps_its_name(self):
        assert Model.data.__name__ == "data"
