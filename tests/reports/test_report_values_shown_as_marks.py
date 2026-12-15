"""Every value a report template prints shows hidden characters as marks (issue #167)."""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from jinja2 import DictLoader
from markupsafe import Markup

from reports.generator import ReportBuilder
from reports.jinja_environment import report_environment

TEMPLATES = Path(__file__).resolve().parents[2] / "src" / "reports"


def _render(template: str, **values) -> str:
    return report_environment(DictLoader({"t.html": template})).get_template("t.html").render(**values)


@pytest.mark.parametrize(
    ("value", "shown"),
    [
        ("name\u202e.txt", "name⟦U+202E⟧.txt"),
        ("name\u0085.txt", "name⟦U+0085⟧.txt"),
        ("name\u2028.txt", "name⟦U+2028⟧.txt"),
        ("name\u2029\x00.txt", "name⟦U+2029⟧⟦U+0000⟧.txt"),
    ],
)
def test_a_value_shows_the_mark_in_running_text_and_in_a_table_cell(value, shown):
    assert _render("<p>Name: {{ v }} found.</p>", v=value) == f"<p>Name: {shown} found.</p>"
    assert _render("<table><tr><td>{{ v }}</td></tr></table>", v=value) == f"<table><tr><td>{shown}</td></tr></table>"


@pytest.mark.parametrize(
    "code",
    [
        # The characters of #218, each named
        pytest.param(0x1160, id="U+1160"),
        pytest.param(0xFFA0, id="U+FFA0"),
        pytest.param(0x200B, id="U+200B"),
        pytest.param(0x2060, id="U+2060"),
        pytest.param(0xFEFF, id="U+FEFF"),
        pytest.param(0x2061, id="U+2061"),
        pytest.param(0x2062, id="U+2062"),
        pytest.param(0x2063, id="U+2063"),
        pytest.param(0x2064, id="U+2064"),
        pytest.param(0x180E, id="U+180E"),
    ],
)
def test_a_character_of_218_is_printed_as_its_mark(code):
    printed = _render("<td>{{ v }}</td>", v=f"n{chr(code)}<b>")

    assert printed == f"<td>n⟦U+{code:04X}⟧&lt;b&gt;</td>"
    assert chr(code) not in printed


def test_a_byte_order_mark_at_the_start_of_a_value_is_printed_as_its_mark():
    printed = _render("<td>{{ v }}</td>", v=chr(0xFEFF) + "name.txt")

    assert printed == "<td>⟦U+FEFF⟧name.txt</td>"


def test_line_breaks_and_tabs_of_a_value_stay():
    assert _render("<td>{{ v }}</td>", v="first\r\nsecond\tthird") == "<td>first\r\nsecond\tthird</td>"


def test_a_printed_value_is_still_escaped():
    assert _render("{{ name }}", name="<b>\u2066</b>") == "&lt;b&gt;⟦U+2066⟧&lt;/b&gt;"


def test_names_that_need_their_marks_and_joiners_are_printed_unchanged():
    for name in ["مرحبا", "שלום\u200f", "\U0001F468\u200d\U0001F469❤\ufe0f", "Café"]:
        assert _render("{{ name }}", name=name) == name


@pytest.mark.parametrize(
    "name",
    [
        # #218 keeps: a profession emoji (joiner and U+FE0F), the flag of
        # Scotland (tag characters), a soft hyphen
        "\U0001F469\u200d\u2695\ufe0f",
        "\U0001F3F4\U000E0067\U000E0062\U000E0073\U000E0063\U000E0074\U000E007F",
        "Wiki\u00adpedia",
    ],
)
def test_the_characters_218_keeps_are_printed_unchanged(name):
    assert _render("{{ name }}", name=name) == name


def test_the_text_of_a_template_is_printed_as_it_is():
    # Only a value gets the marks; the text of the template itself is the application's own
    assert _render("\ufeff<p>a\u200bb {{ v }}</p>", v="x\u200b") == "\ufeff<p>a\u200bb x⟦U+200B⟧</p>"


def test_markup_made_by_the_report_code_is_printed_as_it_is():
    assert _render("{{ html | safe }}", html="<p>\u202e</p>") == "<p>\u202e</p>"
    assert _render("{{ html }}", html=Markup("<i>x</i>")) == "<i>x</i>"


def test_a_value_that_is_no_text_is_printed_as_before():
    assert _render("{{ a }} {{ b }} {{ c }}", a=5, b=None, c=2.5) == "5 None 2.5"


def test_a_value_in_a_macro_and_in_a_string_template_shows_the_mark():
    assert _render("{% macro m(x) %}[{{ x }}]{% endmacro %}{{ m(v) }}", v="\u202e") == "[⟦U+202E⟧]"
    assert report_environment().from_string("{{ v }}").render(v="\u3164") == "⟦U+3164⟧"


def _report_db() -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    conn.execute(
        "CREATE TABLE custom_report_sections (id INTEGER PRIMARY KEY AUTOINCREMENT, evidence_id INTEGER NOT NULL,"
        " title TEXT NOT NULL, content TEXT, sort_order INTEGER NOT NULL DEFAULT 0,"
        " created_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL)"
    )
    conn.execute(
        "CREATE TABLE section_modules (id INTEGER PRIMARY KEY AUTOINCREMENT, section_id INTEGER NOT NULL,"
        " module_id TEXT NOT NULL, config TEXT DEFAULT '{}', sort_order INTEGER NOT NULL DEFAULT 0,"
        " created_at_utc TEXT NOT NULL, updated_at_utc TEXT NOT NULL)"
    )
    return conn


def test_a_report_prints_notes_of_two_lines_without_a_mark_and_a_hidden_character_with_one():
    conn = _report_db()
    try:
        builder = ReportBuilder(conn, evidence_id=1)
        builder.set_title("Report")
        builder.set_case_info(
            case_number="CASE-1",
            evidence_label="name\u202e.txt",
            investigator="Investigator",
            notes="First line\nsecond line",
        )
        first = builder.render_html()
        second = builder.render_html()
    finally:
        conn.close()

    assert "First line\nsecond line" in first
    assert "⟦U+000A⟧" not in first
    assert "name⟦U+202E⟧.txt" in first
    assert "\u202e" not in first
    assert first == second


def _template_line(relative: str, marker: str) -> str:
    """The line of a report template that holds ``marker``."""
    return next(line for line in (TEMPLATES / relative).read_text(encoding="utf-8").splitlines(keepends=True) if marker in line)


def test_the_value_of_web_storage_keeps_its_line_break():
    line = _template_line("appendix/web_storage/template.html", "{{ entry.value }}")

    assert _render(line, entry={"value": "a\nb\u202e"}).strip() == '<td class="col-value">a\nb⟦U+202E⟧</td>'


def test_the_jump_list_times_are_printed_on_two_lines_as_before():
    source = (TEMPLATES / "modules/jump_lists/template.html").read_text(encoding="utf-8")
    start = source.index('<td class="col-access-time">')
    cell = source[start:source.index("</td>", start) + len("</td>")]

    assert _render(cell, entry={"access_time": "2024-01-05 10:00:00"}) == '<td class="col-access-time">2024-01-05\n10:00:00</td>'


def test_the_same_values_give_the_same_text():
    values = {"name": "a\u202eb\x1b"}
    assert _render("{{ name }}", **values) == _render("{{ name }}", **values)


def test_an_error_text_put_together_in_python_is_escaped_and_shows_the_marks():
    from reports.jinja_environment import escaped_text

    assert escaped_text(ValueError("bad <b>name\u202e.txt</b> & \"x\"\nline")) == (
        "bad &lt;b&gt;name⟦U+202E⟧.txt&lt;/b&gt; &amp; &quot;x&quot;\nline"
    )
    assert escaped_text(42) == "42"


class _FailingConnection:
    """A database connection whose query fails with a text that holds a hidden character."""

    row_factory = None

    def execute(self, *args, **kwargs):
        raise sqlite3.OperationalError("no such table: name\u202e<b>")


def test_the_error_text_of_a_report_module_shows_the_mark():
    from reports.appendix import AppendixJumpListsModule

    html = AppendixJumpListsModule().render(_FailingConnection(), evidence_id=1, config={})

    assert 'class="module-error"' in html
    assert "name⟦U+202E⟧&lt;b&gt;" in html
    assert "\u202e" not in html and "<b>" not in html
