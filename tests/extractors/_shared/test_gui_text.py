"""The text functions of the rule "text in the user interface is plain text"."""
from __future__ import annotations

import pytest
from PySide6 import QtGui
from PySide6.QtCore import Qt
from PySide6.QtGui import QTextDocument

from extractors._shared.gui_text import (
    MARKED_CHARACTERS,
    STORED_TEXT_ROLE,
    Markup,
    markup,
    plain_text,
    plain_tooltips,
    shown_text,
)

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


class TestShownTextWithoutMarks:
    @pytest.mark.parametrize("text", ["", "report.pdf", "مرحبا\u200f", "first line\nsecond line"])
    def test_a_text_without_a_character_of_the_list_is_returned_as_it_is(self, text):
        several = shown_text(text, several_lines=True)
        assert several is text
        if "\n" not in text:
            assert shown_text(text) is text

    def test_a_line_feed_alone_is_a_mark_only_on_one_line(self):
        assert shown_text("a\nb") == "a⟦U+000A⟧b"
        assert shown_text("a\nb", several_lines=True) == "a\nb"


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

    @pytest.mark.parametrize("role", [Qt.EditRole, Qt.UserRole])
    def test_a_hidden_character_of_another_role_is_not_marked(self, role):
        assert Model("a\u202eb").data(object(), role) == "a\u202eb"

    def test_the_shown_text_has_the_marks_on_one_line(self):
        assert Model("a\u202eb\nc").data(object(), Qt.DisplayRole) == "a⟦U+202E⟧b⟦U+000A⟧c"
        assert Model("a\u202eb").data(object(), int(Qt.DisplayRole.value)) == "a⟦U+202E⟧b"
        assert Model("a\u202eb").data(object(), role=Qt.DisplayRole) == "a⟦U+202E⟧b"

    def test_the_stored_text_role_gives_the_text_without_the_marks(self):
        assert Model("a\u202eb\nc").data(object(), STORED_TEXT_ROLE) == "a\u202eb\nc"
        assert Model("a\u202eb").data(object(), role=STORED_TEXT_ROLE) == "a\u202eb"
        assert Model(42).data(object(), STORED_TEXT_ROLE) == 42

    def test_the_tooltip_has_the_marks_and_keeps_its_lines(self):
        assert Model("a\u202eb\nc\x00").data(object(), Qt.ToolTipRole) == "a⟦U+202E⟧b\nc⟦U+0000⟧"

    def test_without_a_role_the_text_is_not_changed(self):
        assert Model(MARKUP_TEXT).data(object()) == MARKUP_TEXT
        assert Model("a\u202eb").data(object()) == "a\u202eb"

    def test_a_header_asked_without_a_role_is_not_changed(self):
        # The last argument is the orientation, a Flag that is no number
        assert Model("a\u202eb").headerData(0, Qt.Horizontal) == "a\u202eb"
        assert Model("a\u202eb").headerData(0, Qt.Vertical) == "a\u202eb"

    def test_the_shown_text_of_a_header_has_the_marks(self):
        assert Model("a\u202eb").headerData(0, Qt.Horizontal, Qt.DisplayRole) == "a⟦U+202E⟧b"

    def test_the_stored_text_role_asks_the_model_for_the_display_role_as_qt_names_it(self):
        roles = []

        class Asked:
            @plain_tooltips
            def data(self, index, role=Qt.DisplayRole):
                roles.append(role)
                return "a"

        Asked().data(object(), STORED_TEXT_ROLE)
        Asked().data(object(), role=STORED_TEXT_ROLE)

        assert roles == [Qt.ItemDataRole.DisplayRole, Qt.ItemDataRole.DisplayRole]
        assert all(type(role) is Qt.ItemDataRole for role in roles)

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


def _mark(code: int) -> str:
    return f"\u27e6U+{code:04X}\u27e7"


# Every group of the list, with each end of each range
GROUPS = {
    "C0 control characters": [*range(0x00, 0x20)],
    "delete": [0x7F],
    "C1 control characters": [*range(0x80, 0xA0)],
    "direction embeddings and overrides": [0x202A, 0x202B, 0x202C, 0x202D, 0x202E],
    "direction isolates": [0x2066, 0x2067, 0x2068, 0x2069],
    "fillers": [0x115F, 0x1160, 0x3164, 0xFFA0, 0x2800, 0x034F],
    "line and paragraph separator": [0x2028, 0x2029],
    "characters without width": [0x200B, 0x2060, 0x2061, 0x2062, 0x2063, 0x2064, 0xFEFF, 0x180E],
}

# The characters #218 added to the list
ADDED_BY_218 = [0x1160, 0xFFA0, 0x200B, 0x2060, 0xFEFF, 0x2061, 0x2062, 0x2063, 0x2064, 0x180E]


class TestShownText:
    @pytest.mark.parametrize("group", sorted(GROUPS))
    def test_every_character_of_a_group_is_a_mark(self, group):
        for code in GROUPS[group]:
            assert shown_text(f"a{chr(code)}b") == f"a{_mark(code)}b", hex(code)

    @pytest.mark.parametrize("code", [0x0000, 0x001F, 0x007F, 0x0080, 0x009F, 0x202A, 0x202E, 0x2066, 0x2069, 0x2060, 0x2064])
    def test_each_end_of_a_range_is_a_mark(self, code):
        assert shown_text(chr(code)) == _mark(code)

    @pytest.mark.parametrize(
        "code",
        [
            0x0020, 0x007E, 0x00A0, 0x2027, 0x202F, 0x2065, 0x206A, 0x115E, 0x3165, 0x2801, 0x034E,
            # Beside the characters of #218: a letter, a space, a Mongolian variation selector
            0x1161, 0x3163, 0xFF9F, 0xFFA1, 0x200A, 0x205F, 0xFEFE, 0xFF00, 0x180D, 0x180F,
        ],
    )
    def test_the_neighbour_of_a_range_stays(self, code):
        assert shown_text(chr(code)) == chr(code)

    def test_of_u200b_to_u200f_only_the_zero_width_space_is_a_mark(self):
        # Side by side: a range written one too wide would take a joiner or a direction mark
        assert shown_text("\u200b") == "⟦U+200B⟧"
        assert shown_text("\u200c") == "\u200c"
        assert shown_text("\u200d") == "\u200d"
        assert shown_text("\u200e") == "\u200e"
        assert shown_text("\u200f") == "\u200f"

    @pytest.mark.parametrize("code", ADDED_BY_218)
    @pytest.mark.parametrize("several_lines", [False, True])
    def test_a_character_added_by_218_is_a_mark_on_one_line_and_on_several(self, code, several_lines):
        text = f"first\nname{chr(code)}.txt"
        line_feed = "\n" if several_lines else "⟦U+000A⟧"

        assert shown_text(text, several_lines=several_lines) == f"first{line_feed}name{_mark(code)}.txt"

    @pytest.mark.parametrize("code", ADDED_BY_218)
    def test_a_character_added_by_218_is_a_mark_in_a_cell_a_tooltip_and_markup(self, code):
        stored = f"name{chr(code)}.txt"
        shown = f"name{_mark(code)}.txt"

        assert Model(stored).data(object(), Qt.DisplayRole) == shown
        assert Model(stored).data(object(), Qt.ToolTipRole) == shown
        assert Model(stored).data(object(), STORED_TEXT_ROLE) == stored
        assert plain_text(stored) == shown
        assert markup("<b>{}</b>", stored) == f"<b>{shown}</b>"

    def test_a_byte_order_mark_at_the_start_of_a_value_is_a_mark(self):
        assert shown_text("\ufeffname.txt") == "⟦U+FEFF⟧name.txt"
        assert shown_text("\ufeff", several_lines=True) == "⟦U+FEFF⟧"

    def test_the_list_is_the_one_of_the_rule(self):
        assert set(MARKED_CHARACTERS) == {code for codes in GROUPS.values() for code in codes}

    def test_the_mark_has_upper_case_hex_with_four_digits(self):
        assert shown_text("\x1b") == "⟦U+001B⟧"
        assert shown_text("\u202e") == "⟦U+202E⟧"
        assert shown_text("\u3164") == "⟦U+3164⟧"

    @pytest.mark.parametrize(
        "text",
        [
            "\u200e", "\u200f", "\u200c", "\u200d", "\ufe0f",
            "مرحبا بالعالم.txt",
            "שלום עולם.pdf",
            "\u05e9\u05dc\u05d5\u05dd\u200f.doc",
            "\U0001F468\u200d\U0001F469\u200d\U0001F467",
            "\u2764\ufe0f",
            "\u0645\u06cc\u200c\u062e\u0648\u0627\u0647\u0645",
            "Cafe\u0301.jpg",
            "\U0001F600 smile.png",
            "\U000E0041",
            # Arabic with direction marks, a profession emoji (joiner and
            # U+FE0F), the flag of Scotland (tag characters), a soft hyphen
            "\u200f\u0645\u0631\u062d\u0628\u0627\u200e.txt",
            "\U0001F469\u200d\u2695\ufe0f",
            "\U0001F3F4\U000E0067\U000E0062\U000E0073\U000E0063\U000E0074\U000E007F",
            "Wiki\u00adpedia",
        ],
    )
    def test_characters_that_names_need_stay(self, text):
        assert shown_text(text) == text
        assert shown_text(text, several_lines=True) == text

    @pytest.mark.parametrize(
        "codes",
        [
            pytest.param(range(0xFE00, 0xFE10), id="variation selectors U+FE00 to U+FE0F"),
            pytest.param(range(0xE0100, 0xE01F0), id="variation selectors U+E0100 to U+E01EF"),
            pytest.param(range(0xE0020, 0xE0080), id="tag characters U+E0020 to U+E007F"),
            pytest.param([0x00AD], id="soft hyphen"),
        ],
    )
    def test_the_characters_218_keeps_stay(self, codes):
        for code in codes:
            text = f"a{chr(code)}b"
            assert shown_text(text) == text, hex(code)
            assert shown_text(text, several_lines=True) == text, hex(code)

    def test_a_field_with_several_lines_keeps_line_breaks_and_tabs(self):
        text = "line one\r\nline two\tend"
        assert shown_text(text, several_lines=True) == text
        assert shown_text(text) == "line one⟦U+000D⟧⟦U+000A⟧line two⟦U+0009⟧end"

    def test_a_field_with_several_lines_marks_the_other_characters(self):
        assert shown_text("a\x0b\x0c\x85\u202eb\n", several_lines=True) == "a⟦U+000B⟧⟦U+000C⟧⟦U+0085⟧⟦U+202E⟧b\n"

    @pytest.mark.parametrize("several_lines", [False, True])
    def test_the_line_and_paragraph_separator_are_marks_in_each_mode(self, several_lines):
        assert shown_text("a\u2028b\u2029c", several_lines=several_lines) == "a⟦U+2028⟧b⟦U+2029⟧c"

    def test_a_character_outside_the_bmp_stays_next_to_a_mark(self):
        assert shown_text("\U0001F600\u202e\U0001F600") == "\U0001F600⟦U+202E⟧\U0001F600"

    def test_an_empty_text_stays_empty(self):
        assert shown_text("") == ""
        assert shown_text("", several_lines=True) == ""

    @pytest.mark.parametrize("value", [None, 5, 2.5, b"a\x00", ("a", "\u202e")])
    def test_a_value_that_is_no_text_is_returned_as_it_is(self, value):
        assert shown_text(value) is value

    def test_markup_is_returned_as_it_is(self):
        value = markup("<b>{}</b>", "x")
        assert shown_text(value) is value

    def test_the_text_of_a_mark_is_shown_as_it_is(self):
        assert shown_text("name⟦U+202E⟧.txt") == "name⟦U+202E⟧.txt"

    def test_the_same_text_gives_the_same_result(self):
        text = "a\u202eb\x00c\u3164"
        assert shown_text(text) == shown_text(text) == shown_text(shown_text(text))

    def test_plain_text_and_markup_show_the_marks(self):
        assert plain_text("a\u202eb\nc") == "a⟦U+202E⟧b\nc"
        assert rendered(plain_text("<b>\u202e</b>")) == "<b>⟦U+202E⟧</b>"
        assert markup("<b>{}</b>", "a\u202eb") == "<b>a⟦U+202E⟧b</b>"
        assert markup("<br>").join(["a\x00", markup("<i>{}</i>", "\u2066")]) == "a⟦U+0000⟧<br><i>⟦U+2066⟧</i>"
