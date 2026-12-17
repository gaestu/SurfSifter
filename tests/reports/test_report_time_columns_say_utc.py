"""Every time column of every report module says that its times are UTC (#194).

The report modules print the times as stored, in UTC. A reader of the PDF
has nothing but the header to go by, so every header and every label of a
time carries the mark "(UTC)", in English and in German. A value that is not
UTC says what it is instead: the install date that an installer writes in
the local date of the system ("(local date)").

The test renders the template of every report module and appendix module
with every branch of every condition printed one after the other and with a
stand-in context in which every loop runs twice, so every column and every
label of the template is printed. It does
so three times: with the English and the German texts and with the defaults
of the template (no text). Every header (``<th>``, ``<dt>``) and every label
(an element with a class ending in ``-label``) whose English text names a
time must carry the mark in all three. A header that names a time without
being one, or whose values say their zone themselves, is listed in
``EXCEPTIONS`` with the reason.

The labels that a module builds in Python (the rows of System Information,
the kind of the time of a picture) are checked on their own.
"""
from __future__ import annotations

import re
from html.parser import HTMLParser
from pathlib import Path
from typing import Dict, List, Tuple

import pytest
from jinja2 import FileSystemLoader, Undefined, nodes

from core.database.helpers.image_times import TIME_KIND_LABELS
from reports.appendix.image_list.module import AppendixImageListModule
from reports.jinja_environment import report_environment
from reports.locales import (
    NETWORK_LABEL_KEYS,
    SUPPORTED_LOCALES,
    SYSTEM_INFO_LABEL_KEYS,
    get_field_label,
    get_translations,
)
from reports.modules.images.module import ImagesModule

REPORTS = Path(__file__).resolve().parents[2] / "src" / "reports"

# The marks that say what a time is
UTC_MARK = "(UTC)"
LOCAL_DATE_MARKS = {"en": "(local date)", "de": "(Ortsdatum)"}

# An English header or label that names a time
TIME_WORDS = re.compile(
    r"\b(time|date|created|modified|accessed|expires|seen|used|last run|shutdown|"
    r"downloaded|granted|added|last access|launch|playback|engagement|timestamp|"
    r"period|from|to|until|since|captured|last connected|updated|changed|visited)\b",
    re.IGNORECASE,
)

# (template, English text) -> why the header has no "(UTC)"
EXCEPTIONS: Dict[Tuple[str, str], str] = {
    ("modules/application_execution", "Focus Time"): "a duration, not a point in time",
    ("modules/system_summary", "Focus Time"): "a duration, not a point in time",
    ("modules/system_summary", "Last Connected"): (
        "network profile time: Windows writes local time; each line says UTC or local time (#187)"
    ),
    ("modules/system_summary", "Created"): (
        "network profile time: Windows writes local time; each line says UTC or local time (#187)"
    ),
    ("appendix/tooling_manifest", "Report date"): (
        "the date the investigator gave the report, no time of the evidence"
    ),
}

# Elements that do not get an end tag
VOID_TAGS = {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track", "wbr"}


# ── The stand-in context ─────────────────────────────────────────────────


class _Anything:
    """A value that is true, has every attribute and item, and iterates twice
    (twice, so that ``for key, value in ...`` unpacks)."""

    def __getattr__(self, name):
        if name.startswith("__"):
            raise AttributeError(name)
        return _Anything()

    def __getitem__(self, key):
        return _Anything()

    def __call__(self, *args, **kwargs):
        return _Anything()

    def __iter__(self):
        return iter([_Anything(), _Anything()])

    def __len__(self):
        return 2

    def __bool__(self):
        return True

    def __contains__(self, item):
        return True

    def __str__(self):
        return "1"

    def __int__(self):
        return 1

    def __float__(self):
        return 1.0

    def __index__(self):
        return 1

    def __format__(self, spec):
        try:
            return format(1, spec)
        except (TypeError, ValueError):
            return "1"

    def __lt__(self, other):
        return False

    def __le__(self, other):
        return True

    def __gt__(self, other):
        return True

    def __ge__(self, other):
        return True

    def __eq__(self, other):
        return False

    def __ne__(self, other):
        return True

    def __hash__(self):
        return 1

    def __add__(self, other):
        return other if isinstance(other, str) else 1

    __radd__ = __add__

    def __sub__(self, other):
        return 1

    __rsub__ = __mul__ = __rmul__ = __truediv__ = __rtruediv__ = __floordiv__ = __mod__ = __sub__

    def items(self):
        return [("1", _Anything()), ("2", _Anything())]

    def keys(self):
        return ["1", "2"]

    def values(self):
        return [_Anything(), _Anything()]

    def get(self, key, default=None):
        return _Anything()


class _AnythingUndefined(Undefined):
    """A name the context does not have: behaves like ``_Anything``. A
    ``t.key`` that the texts do not have is still Undefined to ``default()``,
    so the default of the template is printed."""


for _name, _value in list(vars(_Anything).items()):
    if _name in {"__module__", "__qualname__", "__doc__", "__dict__", "__weakref__", "__init__"}:
        continue
    setattr(_AnythingUndefined, _name, _value)


def _templates() -> List[Tuple[str, Path]]:
    """(name, path) of the template of every report module and appendix module."""
    found = []
    for group in ("modules", "appendix"):
        for path in sorted((REPORTS / group).glob("*/template.html")):
            if path.parent.name.startswith("_"):
                continue  # a sample
            found.append((f"{group}/{path.parent.name}", path))
    return found


def _every_branch(statements: list) -> list:
    """The statements with every ``if`` replaced by all its branches, one
    after the other, and the ``else`` of every ``for`` put after the loop:
    the template prints every column and every label it has, whatever its
    conditions."""
    opened = []
    for statement in statements:
        if isinstance(statement, nodes.If):
            opened.extend(_every_branch(statement.body))
            for branch in statement.elif_:
                opened.extend(_every_branch([branch]))
            opened.extend(_every_branch(statement.else_))
        elif isinstance(statement, nodes.For):
            after = statement.else_
            statement.else_ = []
            statement.test = None
            _open(statement)
            opened.append(statement)
            opened.extend(_every_branch(after))
        else:
            if isinstance(statement, nodes.Node):
                _open(statement)
            opened.append(statement)
    return opened


def _open(node: nodes.Node) -> None:
    for field in node.fields:
        value = getattr(node, field, None)
        if isinstance(value, list):
            setattr(node, field, _every_branch(value))
        elif isinstance(value, nodes.Node):
            _open(value)


def _render(path: Path, texts: Dict[str, str]) -> str:
    env = report_environment(FileSystemLoader(str(path.parent)))
    env.undefined = _AnythingUndefined
    tree = env.parse(path.read_text(encoding="utf-8"))
    _open(tree)
    return env.from_string(tree).render(t=texts)


# ── The headers of a rendered template ───────────────────────────────────


class _Headers(HTMLParser):
    """The text of every ``<th>``, ``<dt>`` and element whose class ends in
    ``-label``, in the order of the document."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.texts: List[str] = []
        self._stack: List[Tuple[str, int | None]] = []

    def handle_starttag(self, tag, attrs):
        if tag in VOID_TAGS:
            return
        classes = (dict(attrs).get("class") or "").split()
        if tag in ("th", "dt") or any(name.endswith("-label") for name in classes):
            self.texts.append("")
            self._stack.append((tag, len(self.texts) - 1))
        else:
            self._stack.append((tag, None))

    def handle_startendtag(self, tag, attrs):
        pass

    def handle_endtag(self, tag):
        for depth in range(len(self._stack) - 1, -1, -1):
            if self._stack[depth][0] == tag:
                del self._stack[depth:]
                return

    def handle_data(self, data):
        for _, index in self._stack:
            if index is not None:
                self.texts[index] += data


def _header_texts(html: str) -> List[str]:
    parser = _Headers()
    parser.feed(html)
    parser.close()
    return [" ".join(text.split()) for text in parser.texts]


def _says_its_zone(text: str, locale: str) -> bool:
    return UTC_MARK in text or LOCAL_DATE_MARKS[locale] in text


def _unmarked_time_headers(name: str, rendered: Dict[str, str], seen: set) -> List[str]:
    """The time headers of one template that do not say their zone.

    ``rendered`` maps "en", "de" and "default" to the rendered template;
    ``seen`` collects the exceptions that occurred."""
    headers = {kind: _header_texts(html) for kind, html in rendered.items()}
    counts = {kind: len(texts) for kind, texts in headers.items()}
    assert len(set(counts.values())) == 1, f"{name}: the renderings differ in their headers: {counts}"

    problems = []
    for index, english in enumerate(headers["en"]):
        if not TIME_WORDS.search(english):
            continue
        if (name, english) in EXCEPTIONS:
            seen.add((name, english))
            continue
        for kind, locale in (("en", "en"), ("de", "de"), ("default", "en")):
            text = headers[kind][index]
            if not _says_its_zone(text, locale):
                problems.append(f"{name}: {kind} header {text!r} (English {english!r}) does not say its zone")
    return problems


def _unmarked_in_template(name: str, path: Path, seen: set) -> List[str]:
    """The time headers of a template that do not say their zone."""
    renderings = {
        "en": _render(path, get_translations("en")),
        "de": _render(path, get_translations("de")),
        "default": _render(path, {}),
    }
    return _unmarked_time_headers(name, renderings, seen)


# ── Tests ────────────────────────────────────────────────────────────────


def test_both_languages_are_checked():
    assert set(SUPPORTED_LOCALES) == set(LOCAL_DATE_MARKS)


def test_every_template_of_a_module_is_found():
    names = {name for name, _ in _templates()}
    for expected in ("modules/application_execution", "modules/system_summary", "appendix/cookies", "appendix/file_list"):
        assert expected in names
    assert len(names) >= 30


@pytest.mark.parametrize(("name", "path"), _templates(), ids=[name for name, _ in _templates()])
def test_every_time_column_says_utc(name, path):
    problems = _unmarked_in_template(name, path, set())
    assert not problems, "\n".join(problems)


def test_every_exception_still_occurs():
    seen: set = set()
    for name, path in _templates():
        _unmarked_in_template(name, path, seen)
    assert set(EXCEPTIONS) - seen == set()


def test_the_stand_in_context_prints_the_columns_of_a_table():
    """The stand-in context renders the branches with the table: the time
    headers of a few modules are there, with their mark."""
    by_name = dict(_templates())
    english = {name: _header_texts(_render(by_name[name], get_translations("en"))) for name in by_name}

    assert "Last Run (UTC)" in english["modules/application_execution"]
    assert "Last Run (UTC)" in english["modules/system_summary"]
    assert "Install Date (local date)" in english["modules/system_summary"]
    assert "Install Date (local date)" in english["modules/installed_applications"]
    assert "Created (UTC)" in english["modules/cookies"]
    assert "Expires (UTC)" in english["modules/cookies"]
    assert "Downloaded (UTC):" in english["modules/downloaded_images"]
    assert "Captured (UTC):" in english["modules/screenshots"]
    assert "Timestamp (UTC)" in english["appendix/download_audit"]
    assert "Modified (UTC)" in english["appendix/file_list"]


def test_a_time_column_without_the_mark_is_reported():
    """The check fails on a time column without the mark, in any of the three renderings."""
    marked = "<table><tr><th>Last Run (UTC)</th><th>Name</th></tr></table>"
    unmarked = "<table><tr><th>Last Run</th><th>Name</th></tr></table>"
    german_unmarked = "<table><tr><th>Letzte Ausführung</th><th>Name</th></tr></table>"
    label_unmarked = '<div><span class="info-label">Downloaded:</span> 1</div>'

    assert _unmarked_time_headers("x", {"en": marked, "de": marked, "default": marked}, set()) == []
    assert _unmarked_time_headers("x", {"en": unmarked, "de": marked, "default": marked}, set())
    assert _unmarked_time_headers("x", {"en": marked, "de": german_unmarked, "default": marked}, set())
    assert _unmarked_time_headers("x", {"en": marked, "de": marked, "default": unmarked}, set())
    assert _unmarked_time_headers(
        "x", {"en": label_unmarked, "de": label_unmarked, "default": label_unmarked}, set()
    )


# Labels a module builds in Python


@pytest.mark.parametrize("locale", sorted(LOCAL_DATE_MARKS))
def test_the_time_rows_of_system_information_say_utc(locale):
    assert get_field_label("system:install_date", locale).endswith(UTC_MARK)
    assert get_field_label("system:last_shutdown", locale).endswith(UTC_MARK)

    for indicator in list(SYSTEM_INFO_LABEL_KEYS) + list(NETWORK_LABEL_KEYS):
        if indicator == "network:profile_last_connected":
            continue  # a network profile time, marked per line (#187)
        if TIME_WORDS.search(get_field_label(indicator, "en")):
            assert _says_its_zone(get_field_label(indicator, locale), locale), indicator


@pytest.mark.parametrize("locale", sorted(LOCAL_DATE_MARKS))
def test_the_kinds_of_the_time_of_a_picture_say_utc(locale):
    t = get_translations(locale)
    for kind in TIME_KIND_LABELS:
        assert ImagesModule._time_label(kind, t).endswith(UTC_MARK), kind
        assert AppendixImageListModule._time_label({"ts_kind": kind}, t).endswith(UTC_MARK), kind
    assert AppendixImageListModule._time_label({}, t).endswith(UTC_MARK)
    assert AppendixImageListModule._time_label({}, {}).endswith(UTC_MARK)
    # A time of no known kind (a database without image_discoveries)
    assert ImagesModule._time_label(None, t).endswith(UTC_MARK)
    assert ImagesModule._time_label(None, {}).endswith(UTC_MARK)
