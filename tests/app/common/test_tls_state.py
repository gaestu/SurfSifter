"""The TLS texts of the views and the rule for tables that show values (issue #201)."""
from __future__ import annotations

import ast
from pathlib import Path

from app.common.tls_state import TLS_COLUMN_TOOLTIP
from reports.locales import get_translations

SRC = Path(__file__).resolve().parents[3] / "src"


def test_the_tooltip_is_the_sentence_of_the_report():
    assert TLS_COLUMN_TOOLTIP == get_translations("en")["audit_tls_verified_note"]


def _tables_a_key_press_can_edit(tree: ast.AST) -> list:
    """The tables made with ``QTableWidget(...)`` in a function that does not
    call ``setEditTriggers(...NoEditTriggers)`` on the same name."""
    found = []
    for function in [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]:
        locked = {
            ast.unparse(call.func.value) for call in ast.walk(function)
            if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
            and call.func.attr == "setEditTriggers" and len(call.args) == 1
            and ast.unparse(call.args[0]).endswith(".NoEditTriggers")
        }
        for node in ast.walk(function):
            if isinstance(node, ast.Call) and ast.unparse(node.func) == "QTableWidget":
                target = next((
                    ast.unparse(n.targets[0]) for n in ast.walk(function)
                    if isinstance(n, ast.Assign) and n.value is node
                ), "(not assigned)")
                if target not in locked:
                    found.append(f"{function.name}: {target}")
    return found


def test_no_table_of_values_can_be_edited():
    """A ``QTableWidget`` opens an editor on F2 or a double click unless told not to:
    the view then shows a value that is not in the evidence."""
    tables, editable = 0, []
    for path in sorted(SRC.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        if "QTableWidget(" not in text:
            continue
        tables += text.count("QTableWidget(")
        editable += [f"{path.relative_to(SRC)}: {entry}" for entry in _tables_a_key_press_can_edit(ast.parse(text))]

    assert tables > 10
    assert editable == []


def test_the_scan_finds_an_editable_table():
    tree = ast.parse(
        "def build(self):\n    self.a = QTableWidget()\n    self.b = QTableWidget()\n"
        "    self.b.setEditTriggers(QTableWidget.NoEditTriggers)\n"
    )

    assert _tables_a_key_press_can_edit(tree) == ["build: self.a"]
