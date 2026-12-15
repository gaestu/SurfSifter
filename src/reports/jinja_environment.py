"""
The Jinja environment of every report template.

A value from an evidence can hold characters that draw nothing or that
change the order in which the characters around them are drawn (a direction
override, a control character, a filler, a character without width). Printed
as they are, such a value
reads differently in the report from what is stored. Every text value that
is not markup goes through ``shown_text()`` of ``app.common.gui_text`` when
a template prints it (Jinja's ``finalize``), so each of these characters is
printed as a mark of the form ``⟦U+202E⟧``; the list of characters is
``MARKED_CHARACTERS`` there. A line feed, a carriage return and a tab of a
value stay: HTML draws them as a space, or as a line break where the style
keeps line breaks, and nothing after them is cut off.

A value made markup in the template (``|safe``, ``|e``, ``|escape``,
``|forceescape``, ``|urlize``, ``|xmlattr``, one of these applied through
``|map``, or joined with markup by ``~``, ``|join`` or ``|replace``)
is printed as it is, so do not use these on a value. A value that is not a
``str`` is printed as Jinja prints it, without marks. The output of a macro
or of a report module and the section text the investigator wrote in the
editor are markup and are printed as they are. The same value always gives
the same text, so a report made twice from the same case has the same text.

HTML that report code puts together in Python (the error text of a module)
takes each value with ``escaped_text()``, which escapes it and applies the
same marks.

Every report module makes its environment with ``report_environment()``.
``tests/app/test_gui_text_shows_marks.py`` fails on a Jinja environment or
template made in another way (``Environment``, ``SandboxedEnvironment``,
``Template``), on a ``finalize`` set or replaced (``env.finalize = ...``,
``overlay(finalize=...)``), on ``html.escape`` in report code and on a
template that uses the filters above on a value.
"""
from __future__ import annotations

import html
from typing import Any, Optional

from jinja2 import BaseLoader, Environment
from markupsafe import Markup

from app.common.gui_text import shown_text

__all__ = ["escaped_text", "printed_value", "report_environment"]


def printed_value(value: Any) -> Any:
    """What a template prints for ``value``: a text with the marks of ``shown_text()``, its line breaks and tabs kept."""
    if isinstance(value, Markup) or not isinstance(value, str):
        return value
    return shown_text(value, several_lines=True)


def escaped_text(value: Any) -> str:
    """
    A value for HTML put together in Python: escaped, with the marks of ``printed_value()``.

    For the error text of a report module: ``f'<div class="module-error">Error:
    {escaped_text(exc)}</div>'``. ``value`` is turned into a text with ``str()``.
    """
    return html.escape(printed_value(str(value)), quote=True)


def report_environment(loader: Optional[BaseLoader] = None) -> Environment:
    """
    A Jinja environment for a report template: autoescape, and every printed text value with the marks.

    ``loader`` is the loader of the templates (``None`` for a template made
    with ``from_string``).
    """
    return Environment(loader=loader, autoescape=True, finalize=printed_value)
