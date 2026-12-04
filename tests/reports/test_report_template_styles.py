"""The <style> blocks of the report templates are well-formed CSS (issue #133).

A rule of the System Summary template was never closed. WeasyPrint read the
22 rules after it as rules nested in that one, and it does not support CSS
nesting, so it dropped them without a warning. This test covers every HTML
template under ``src/reports`` (report modules, appendix modules and the page
templates), also templates added later.

Two checks, because each one misses what the other finds:

- a brace check that skips comments and strings: an open block, a ``}``
  without ``{``, a comment or a string that is never closed. tinycss2 reports
  none of these as a parse error.
- a parse with tinycss2, the CSS parser of WeasyPrint: no parse error, and no
  rule read inside another rule.

Jinja comments, statements and expressions inside a <style> block are
removed before the checks, so both branches of an ``{% if %}`` are checked.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import List

import pytest

# Not declared in pyproject.toml: WeasyPrint, a main dependency, requires it
# and parses the report CSS with it.
import tinycss2

import reports

REPORTS_DIR = Path(reports.__file__).parent
TEMPLATES = sorted(REPORTS_DIR.rglob("*.html"))

STYLE_RE = re.compile(r"<style\b[^>]*>(.*?)</style>", re.S | re.I)
JINJA_RE = re.compile(r"\{#.*?#\}|\{%.*?%\}|\{\{.*?\}\}", re.S)


def _stylesheets(path: Path) -> List[str]:
    """The <style> blocks of a template, Jinja removed (line numbers kept)."""
    text = path.read_text(encoding="utf-8")
    return [
        JINJA_RE.sub(lambda m: "\n" * m.group(0).count("\n"), m.group(1))
        for m in STYLE_RE.finditer(text)
    ]


def _brace_errors(css: str) -> List[str]:
    """Unbalanced braces and open comments or strings, outside comments and strings."""
    errors: List[str] = []
    open_lines: List[int] = []
    line, i, n = 1, 0, len(css)
    while i < n:
        char = css[i]
        if css.startswith("/*", i):
            end = css.find("*/", i + 2)
            if end < 0:
                errors.append(f"line {line}: comment never closed")
                break
            line += css.count("\n", i, end)
            i = end + 2
            continue
        if char in "\"'":
            j = i + 1
            while j < n and css[j] not in (char, "\n"):
                j += 2 if css[j] == "\\" else 1
            if j >= n or css[j] != char:
                errors.append(f"line {line}: string never closed")
            i = j + 1
            continue
        if char == "\\":
            i += 2
            continue
        if char == "\n":
            line += 1
        elif char == "{":
            open_lines.append(line)
        elif char == "}":
            if open_lines:
                open_lines.pop()
            else:
                errors.append(f"line {line}: '}}' without '{{'")
        i += 1
    errors.extend(f"line {start}: block never closed" for start in open_lines)
    return errors


def _parse_errors(css: str) -> List[str]:
    """tinycss2 parse errors, and rules read inside another rule."""
    errors: List[str] = []

    def check(rules, where: str) -> None:
        for rule in rules:
            if rule.type == "error":
                errors.append(f"{where}line {rule.source_line}: {rule.message}")
            elif rule.type == "qualified-rule":
                content = tinycss2.parse_blocks_contents(
                    rule.content, skip_comments=True, skip_whitespace=True
                )
                for item in content:
                    if item.type == "error":
                        errors.append(f"{where}line {item.source_line}: {item.message}")
                    elif item.type in ("qualified-rule", "at-rule"):
                        errors.append(
                            f"{where}line {item.source_line}: rule read inside "
                            f"the rule of line {rule.source_line}"
                        )
            elif (
                rule.type == "at-rule"
                and rule.content is not None
                and rule.lower_at_keyword in ("media", "supports")
            ):
                check(
                    tinycss2.parse_rule_list(
                        rule.content, skip_comments=True, skip_whitespace=True
                    ),
                    f"@{rule.lower_at_keyword}: ",
                )

    check(tinycss2.parse_stylesheet(css, skip_comments=True, skip_whitespace=True), "")
    return errors


def test_templates_are_found() -> None:
    """The search finds the templates of all three folders."""
    folders = {path.relative_to(REPORTS_DIR).parts[0] for path in TEMPLATES}
    assert {"modules", "appendix", "templates"} <= folders


@pytest.mark.parametrize(
    "path", TEMPLATES, ids=lambda path: path.relative_to(REPORTS_DIR).as_posix()
)
def test_style_blocks_are_well_formed(path: Path) -> None:
    for css in _stylesheets(path):
        assert _brace_errors(css) == []
        assert _parse_errors(css) == []


@pytest.mark.parametrize(
    "css",
    [
        pytest.param(".a { color: red;\n.b { color: blue; }", id="open-block-before-rule"),
        pytest.param(".a { color: red; }\n.b { color: blue;", id="open-block-at-end"),
        pytest.param(".a { color: red; }}\n.b { color: blue; }", id="close-without-open"),
        pytest.param(".a { color: red; }\n/* note\n.b { color: blue; }", id="open-comment"),
        pytest.param('.a { content: "x; }\n.b { color: blue; }', id="open-string"),
        pytest.param("@media print { .a { color: red; }", id="open-media"),
    ],
)
def test_checks_find_broken_css(css: str) -> None:
    assert _brace_errors(css) or _parse_errors(css)


def test_parse_check_finds_the_rules_of_an_open_block() -> None:
    """The case of #133: the rules after an open block are read inside it."""
    css = ".a {\n    width: 1px;\n.b { color: red; }\n@media print { .c { color: blue; } }\n"
    assert _brace_errors(css) == ["line 1: block never closed"]
    assert _parse_errors(css) == [
        "line 3: rule read inside the rule of line 1",
        "line 4: rule read inside the rule of line 1",
    ]


def test_jinja_inside_style_is_removed() -> None:
    css = '{%- if x %}\n.a { content: "{{ t.page }}"; }\n{%- endif %}\n'
    stripped = JINJA_RE.sub("", css)
    assert "{%" not in stripped and "{{" not in stripped
    assert _brace_errors(stripped) == []
    assert _parse_errors(stripped) == []
