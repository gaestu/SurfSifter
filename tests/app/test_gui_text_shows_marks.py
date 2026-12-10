"""
Characters that draw nothing or change the reading order are shown as marks: a scan of the source code.

The rule is in ``extractors/_shared/gui_text.py`` (``shown_text``) and, for
the reports, in ``reports/jinja_environment.py``. ``PlainLabel``,
``PlainMessageBox``, ``plain_text()`` and ``markup()`` apply it themselves;
this scan names the other places where a text is shown and the rule is not
applied:

- a ``data`` method of a model (a method ``data`` with a parameter ``role``)
  without ``@plain_tooltips``;
- an item of a table, list or tree widget (``QTableWidgetItem``,
  ``QListWidgetItem``, ``QTreeWidgetItem``, ``QStandardItem``) made with a
  text that is not written in the code (for a ``QTreeWidgetItem`` also a
  list of texts held in a name), an item whose ``setText`` is given such a
  text, ``setData`` / ``setItemData`` with such a text for ``DisplayRole``
  or ``EditRole`` (also ``model.setData(index, value)``, whose role is
  ``EditRole``), a ``QStringListModel`` or ``setStringList`` with such
  texts, and ``addItem`` / ``addItems`` of a ``QListWidget`` with such a
  text: the item takes its text with ``shown_item()``, which keeps the
  stored text for a copy;
- an item made with an f-string of ``shown_text()`` parts (two lines of a
  list entry) that is not given the stored text with
  ``setData(STORED_TEXT_ROLE, ...)``;
- a single-line field given such a text without ``shown_text()`` (one line):
  a window title, a tab title, an entry of a ``QComboBox`` that is not
  editable, a read-only ``QLineEdit``;
- a read-only text box (``QTextEdit``, ``QPlainTextEdit`` set read-only,
  every ``QTextBrowser``) given such a text with ``setPlainText`` without
  ``shown_text(..., several_lines=True)``;
- a Jinja environment or template made in another way than with
  ``reports.jinja_environment.report_environment`` (``Environment``,
  ``SandboxedEnvironment``, ``ImmutableSandboxedEnvironment``,
  ``NativeEnvironment``, ``Template`` of jinja2), ``finalize`` set on an
  object (``env.finalize = ...``) or given to ``overlay()``;
- ``html.escape`` or ``markupsafe.escape`` in report code (``reports/``):
  a value goes into HTML put together in Python with ``escaped_text()``;
- a report template (``reports/**/*.html``) that makes a value markup:
  ``|safe`` on anything but ``module.rendered_html`` and
  ``section.content``, ``|e``, ``|escape``, ``|forceescape``, ``|urlize``,
  ``|xmlattr``, one of these applied through ``|map``, ``~`` / ``|join`` /
  ``|replace`` with an operand or an
  argument that is one of these filters or a call (a macro), a value marked
  safe and ``{% autoescape %}``.

A widget is followed by the name of the variable or attribute it is kept
under, in the class that makes it and in the classes derived from it
(also in another module), in the rest of the module for code outside a
class, and as a parameter annotated with its class. A widget is made by
its Qt class, a class of src derived from it, or a function whose return
annotation is the class (``_add_browser_filter() -> QComboBox``). A combo
box is editable, and a field read-only, where its class or a base class
calls ``setEditable`` / ``setReadOnly`` on that name.

A text written in the code is a literal, an f-string whose places are only
numbers with a format that a text does not take (a number type other than
``c``, or a grouping: ``{count:,}``, ``{size:.2f}``, ``{total:d}``; a width
or a precision alone takes a text too), ``len()`` or ``shown_text()``, a
name in capital letters (a constant), or ``tr()`` of a literal.

What the scan does not see:

- a widget passed as a parameter without an annotation, or kept under
  another name than the one it was made with outside the class, and a
  widget that a function without a return annotation makes;
- a read-only field or text box whose text the class reads back
  (``text()``, ``toPlainText()``): it holds a value of the program (a path
  chosen in a file dialog), and a mark in it would change that value;
  an editable field or combo box holds what the user types or picks and is
  not checked either (the Domain filter of Available Downloads gives its
  entries with ``shown_text()``; the sequence box of the screenshot dialogs
  and the tag completer show their entries as stored);
- an item whose ``setText`` or ``setData`` is called under a name that was
  not made from an item class or ``shown_item()`` in the class, except a
  ``setData`` with a shown role, which is checked on any name;
- a list of texts given to a ``QTreeWidgetItem`` under a name that the
  scan takes for the parent (a tree widget or an item known in the class,
  ``self``, ``parent``, a name in capitals). A tree widget or an item made
  elsewhere is taken for a list of texts and reported;
- an attribute that a method of a base class fills but that only a derived
  class makes: the base class does not know what the attribute holds;
- ``setData`` / ``setItemData`` whose role is held in a variable
  (``item.setData(role, name)``) or given as a number
  (``node.setData(0, 0, name)``);
- ``Template`` imported from jinja2 under another name
  (``from jinja2 import Template as T``), ``finalize`` set with
  ``setattr(env, "finalize", ...)``, and ``html`` or ``markupsafe``
  imported under another name (``import markupsafe as ms``);
- ``appendPlainText`` / ``insertPlainText`` on a read-only text box, and a
  ``QLineEdit`` made read-only by a keyword (``QLineEdit(readOnly=True)``);
- two widgets of one class with the same last name (``self.c`` and a local
  ``c``): ``setEditable`` on one exempts the other combo box, and the text of
  one read back (``text()``, ``toPlainText()``) exempts the other read-only
  field or text box; ``setReadOnly`` on one makes the other checked (a
  report, not a miss);
- a ``headerData`` method (its texts are written in the code);
- other widgets with a text: buttons, check boxes, radio buttons, group
  boxes, menus and actions, the status bar, header labels, ``QInputDialog``
  default values (an editable value), ``QCompleter`` entries;
- a value that a model, an item or a field takes from another function that
  already applied the rule (the scan wants the call at the place);
- HTML that report code puts together in Python without ``html.escape``
  (an f-string with a value and no escape at all), a ``Markup()`` made in
  Python, a variable of a template that holds markup and is joined with a
  value by ``~`` or ``|join``, and the text of a report section written by
  the investigator, which is printed as written;
- a page shown in a web view.
"""
from __future__ import annotations

import ast
import re
import shutil
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from jinja2 import nodes as jinja_nodes

from reports.jinja_environment import report_environment
from tests.app.test_gui_text_is_plain import SRC, _argument, _called, _is_literal, _last_name

# The module that defines the rule, and the one place that makes a Jinja environment
HELPER = "extractors/_shared/gui_text.py"
REPORT_ENVIRONMENT = "reports/jinja_environment.py"

ITEM_CLASSES = {"QTableWidgetItem", "QListWidgetItem", "QTreeWidgetItem", "QStandardItem"}
# What the scan follows by name: the class (or helper) that makes it, and its kind
KINDS = {
    "QComboBox": "combo",
    "QListWidget": "list",
    "QLineEdit": "line",
    "QTextEdit": "text",
    "QPlainTextEdit": "text",
    "QTextBrowser": "browser",
    "PlainMessageBox": "message_box",
    "QTreeWidget": "tree",
    "shown_item": "item",
    **{name: "item" for name in ITEM_CLASSES},
}
# A number with a format that only a number takes: a number type (not ``c``,
# which makes a character of a number) or a grouping. ``{name:>20}`` or
# ``{name:.5}`` also take a text.
NUMBER_FORMAT = re.compile(r"^(?:.?[<>^=])?[+\- ]?#?0?\d*(?:[,_](?:\.\d+)?[bdeEfFgGnoxX%]?|(?:\.\d+)?[bdeEfFgGnoxX%])$")
# The names under which jinja2 makes an environment or a template of its own
JINJA_FACTORIES = {"Environment", "SandboxedEnvironment", "ImmutableSandboxedEnvironment", "NativeEnvironment"}
JINJA_TEMPLATES = {"Template", "NativeTemplate"}
SHOWN_ROLES = {"DisplayRole", "EditRole"}


def _walk(node: ast.AST) -> list[ast.AST]:
    """``ast.walk`` of a module or a class, made once: the scan reads every module several times."""
    walked = getattr(node, "_walked", None)
    if walked is None:
        walked = list(ast.walk(node))
        node._walked = walked
    return walked


def _is_fixed(node: ast.AST | None) -> bool:
    """A text written in the code, or one whose places can hold no character of the rule."""
    if _is_literal(node):
        return True
    if isinstance(node, (ast.Name, ast.Attribute)):
        name = _last_name(node)
        return name.isupper() and any(character.isalpha() for character in name)
    if isinstance(node, ast.IfExp):
        return _is_fixed(node.body) and _is_fixed(node.orelse)
    if isinstance(node, ast.JoinedStr):
        for value in node.values:
            if isinstance(value, ast.Constant):
                continue
            spec = value.format_spec
            if value.conversion == -1 and spec is not None and all(isinstance(part, ast.Constant) for part in spec.values):
                if NUMBER_FORMAT.match("".join(part.value for part in spec.values)):
                    continue
            if isinstance(value.value, ast.Call) and _called(value.value) in {"len", "shown_text"}:
                continue
            return False
        return True
    return False


def _several_lines(node: ast.Call) -> bool:
    return any(
        item.arg == "several_lines" and isinstance(item.value, ast.Constant) and item.value.value is True
        for item in node.keywords
    )


def _is_shown(node: ast.AST | None, several_lines: bool = False) -> bool:
    """A text with the rule: written in the code, or ``shown_text()`` (with ``several_lines`` for a text box)."""
    if _is_fixed(node):
        return True
    if isinstance(node, ast.IfExp):
        return _is_shown(node.body, several_lines) and _is_shown(node.orelse, several_lines)
    if isinstance(node, ast.Call) and _called(node) == "shown_text":
        return _several_lines(node) == several_lines
    return False


def _has_shown_part(node: ast.AST | None) -> bool:
    """An f-string with a ``shown_text()`` place: a text shown with the marks, put together in the code."""
    return isinstance(node, ast.JoinedStr) and any(
        isinstance(value, ast.FormattedValue) and isinstance(value.value, ast.Call) and _called(value.value) == "shown_text"
        for value in node.values
    )


def _annotation_name(node: ast.AST | None) -> str:
    """``QComboBox`` for ``QComboBox``, ``"QComboBox"``, ``Optional[QComboBox]`` and ``QComboBox | None``."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        try:
            return _annotation_name(ast.parse(node.value, mode="eval").body)
        except SyntaxError:
            return ""
    if isinstance(node, ast.Subscript):
        return _annotation_name(node.slice)
    if isinstance(node, ast.BinOp):
        return _annotation_name(node.left) or _annotation_name(node.right)
    return _last_name(node)


@dataclass
class Context:
    """What the scan knows about all of ``src``: the classes by name and what a class or a function of src makes."""

    classes: dict[str, list[ast.ClassDef]] = field(default_factory=lambda: defaultdict(list))
    # A class of src derived from a widget class, or a function whose return
    # annotation is one (``_add_browser_filter() -> QComboBox``): its kind
    makers: dict[str, str] = field(default_factory=lambda: dict(KINDS))
    facts: dict[int, "Facts"] = field(default_factory=dict)


def build_context(trees: list[ast.AST]) -> Context:
    context = Context()
    bases: dict[str, set[str]] = defaultdict(set)
    returns: dict[str, str] = {}
    for tree in trees:
        for node in _walk(tree):
            if isinstance(node, ast.ClassDef):
                context.classes[node.name].append(node)
                bases[node.name].update(_last_name(base) for base in node.bases)
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.returns is not None:
                returns[node.name] = _annotation_name(node.returns)
    for _ in range(5):  # a class derived from a class of src derived from a widget class
        for name, names in bases.items():
            for base in names:
                if base in context.makers and name not in KINDS:
                    context.makers.setdefault(name, context.makers[base])
    for name, returned in returns.items():
        if returned in context.makers and name not in KINDS:
            context.makers.setdefault(name, context.makers[returned])
    return context


@dataclass
class Facts:
    """What a class (with its base classes) or the rest of a module does with its names."""

    made: dict[str, set[str]]  # kind -> names that hold one
    editable: set[str]
    read_only: set[str]
    read_back: set[str]
    stored: set[str]  # names given a text under STORED_TEXT_ROLE

    def __or__(self, other: "Facts") -> "Facts":
        made = defaultdict(set)
        for kind in set(self.made) | set(other.made):
            made[kind] = self.made.get(kind, set()) | other.made.get(kind, set())
        return Facts(
            made,
            self.editable | other.editable,
            self.read_only | other.read_only,
            self.read_back | other.read_back,
            self.stored | other.stored,
        )

    def names(self, kind: str) -> set[str]:
        return self.made.get(kind, set())


def _targets(node: ast.AST) -> list[str]:
    targets = node.targets if isinstance(node, ast.Assign) else [node.target]
    return [name for name in (_last_name(target) for target in targets) if name]


def _made_names(nodes: list[ast.AST], makers: dict[str, str]) -> dict[str, set[str]]:
    """Names that hold an object of each kind: made by a maker, passed on through a name, or a parameter annotated with one."""
    holds: dict[str, set[str]] = defaultdict(set)
    for node in nodes:
        if isinstance(node, ast.arg) and node.annotation is not None:
            kind = makers.get(_annotation_name(node.annotation))
            if kind:
                holds[node.arg].add(kind)
    assignments = [node for node in nodes if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value]
    for _ in range(3):
        changed = False
        for node in assignments:
            value = node.value
            if isinstance(value, ast.Call):
                kind = makers.get(_called(value))
                kinds = {kind} if kind else set()
            elif isinstance(value, (ast.Name, ast.Attribute)):
                kinds = holds.get(_last_name(value), set())
            else:
                continue
            for target in _targets(node) if kinds else []:
                if not kinds <= holds[target]:
                    holds[target] |= kinds
                    changed = True
        if not changed:
            break
    made: dict[str, set[str]] = defaultdict(set)
    for name, kinds in holds.items():
        for kind in kinds:
            made[kind].add(name)
    return made


def _names_set(nodes: list[ast.AST], setter: str) -> set[str]:
    """Names on which the code calls ``setter`` with ``True`` (``setReadOnly``, ``setEditable``)."""
    names = set()
    for node in nodes:
        if isinstance(node, ast.Call) and _called(node) == setter and isinstance(node.func, ast.Attribute):
            flag = _argument(node, 0)
            if flag is None or (isinstance(flag, ast.Constant) and flag.value is True):
                names.add(_last_name(node.func.value))
    return names


def _read_back_names(nodes: list[ast.AST]) -> set[str]:
    """Names whose text the code reads (``x.text()``, ``x.toPlainText()``)."""
    return {
        _last_name(node.func.value)
        for node in nodes
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in {"text", "toPlainText", "toHtml"}
        and not node.args
    }


def _stored_names(nodes: list[ast.AST]) -> set[str]:
    """Names given a value under ``STORED_TEXT_ROLE`` (``item.setData(STORED_TEXT_ROLE, text)``)."""
    return {
        _last_name(node.func.value)
        for node in nodes
        if isinstance(node, ast.Call)
        and _called(node) == "setData"
        and isinstance(node.func, ast.Attribute)
        and any(_last_name(argument) == "STORED_TEXT_ROLE" for argument in node.args)
    }


def _facts_of(nodes: list[ast.AST], context: Context) -> Facts:
    return Facts(
        _made_names(nodes, context.makers),
        _names_set(nodes, "setEditable"),
        _names_set(nodes, "setReadOnly"),
        _read_back_names(nodes),
        _stored_names(nodes),
    )


def _class_facts(node: ast.ClassDef, context: Context, seen: frozenset[str] = frozenset()) -> Facts:
    """The facts of a class and of its base classes in src: an attribute made in a base class is known in the class."""
    if id(node) in context.facts:
        return context.facts[id(node)]
    facts = _facts_of(_walk(node), context)
    for base in node.bases:
        name = _last_name(base)
        if name in seen or name == node.name:
            continue
        for base_node in context.classes.get(name, []):
            facts = facts | _class_facts(base_node, context, seen | {node.name})
    context.facts[id(node)] = facts
    return facts


def _scopes(tree: ast.Module, context: Context) -> list[tuple[list[ast.AST], Facts]]:
    """Each top-level class with what it and its base classes know, and the rest of the module."""
    scopes = []
    rest: list[ast.AST] = []
    for statement in tree.body:
        if isinstance(statement, ast.ClassDef):
            scopes.append((_walk(statement), _class_facts(statement, context)))
        else:
            rest.extend(_walk(statement))
    scopes.append((rest, _facts_of(rest, context)))
    return scopes


def _is_item(node: ast.AST | None, facts: Facts) -> bool:
    """An item made in the code: an item class, ``shown_item()``, or a name that holds one."""
    if isinstance(node, ast.Call) and KINDS.get(_called(node)) == "item":
        return True
    return isinstance(node, (ast.Name, ast.Attribute, ast.Subscript)) and _last_name(node) in facts.names("item")


def _role_name(node: ast.AST) -> str:
    """``DisplayRole`` for ``Qt.DisplayRole`` and ``Qt.ItemDataRole.DisplayRole``; ``role`` for any other role; '' for no role."""
    if isinstance(node, ast.BinOp):
        return _role_name(node.left) or _role_name(node.right)
    name = _last_name(node) if isinstance(node, (ast.Name, ast.Attribute)) else ""
    if name in SHOWN_ROLES:
        return name
    return "role" if "role" in name.lower() else ""


def _shown_role_value(node: ast.Call) -> ast.AST | None:
    """
    The value that ``setData`` / ``setItemData`` gives to a role that is shown (``DisplayRole``, ``EditRole``).

    ``item.setData(role, value)``, ``tree_item.setData(column, role, value)``,
    ``standard_item.setData(value, role)``, ``model.setData(index, value, role)``
    and ``model.setData(index, value)`` (the role is ``EditRole``);
    ``combo.setItemData(index, value, role)``.
    """
    arguments = node.args
    keyword_role = next((item.value for item in node.keywords if item.arg == "role"), None)
    roles = [(position, _role_name(argument)) for position, argument in enumerate(arguments) if _role_name(argument)]
    if keyword_role is not None:
        return arguments[1] if len(arguments) > 1 and _role_name(keyword_role) in SHOWN_ROLES else None
    if not roles:
        # model.setData(index, value): the role is EditRole
        return arguments[1] if _called(node) == "setData" and len(arguments) == 2 else None
    position, name = roles[-1]
    if name not in SHOWN_ROLES:
        return None
    if _called(node) == "setItemData" or len(arguments) == 3 and position == 2:
        return arguments[1] if len(arguments) > 1 else None
    if len(arguments) == 3 and position == 1:
        return arguments[2]
    if len(arguments) == 2:
        return arguments[1 - position]
    return None


def _item_texts(node: ast.Call, facts: Facts) -> list[ast.AST]:
    """The texts given to the constructor of an item."""
    name = _called(node)
    arguments = [argument for argument in node.args if not (isinstance(argument, ast.Call) and _called(argument) == "QIcon")]
    if name == "QTreeWidgetItem":
        # QTreeWidgetItem(strings), (parent, strings), (parent), (parent, preceding);
        # a parent is a tree widget or an item, a number is a type
        texts: list[ast.AST] = []
        for argument in arguments:
            if isinstance(argument, (ast.List, ast.Tuple)):
                texts.extend(argument.elts)
            elif isinstance(argument, ast.Constant) or _is_item(argument, facts):
                continue
            elif isinstance(argument, (ast.Name, ast.Attribute)) and (
                _last_name(argument) in facts.names("tree") or _last_name(argument) in {"self", "parent"}
                or _last_name(argument).isupper()
            ):
                continue
            else:
                # A list held in a name, a comprehension, a call: texts that are not written here
                texts.append(argument)
        return texts
    # QTableWidgetItem(text) / QListWidgetItem(text, parent) / QStandardItem(text):
    # the first argument that is no icon; QTableWidgetItem(type) is a number
    return arguments[:1]


def _jinja_names(tree: ast.AST) -> set[str]:
    """Names that the module imports from jinja2."""
    return {
        alias.asname or alias.name
        for node in _walk(tree)
        if isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "jinja2"
        for alias in node.names
    }


def _is_html_escape(node: ast.Call, escapes: set[str]) -> bool:
    """``html.escape(...)``, ``markupsafe.escape(...)`` or an ``escape`` imported from them."""
    func = node.func
    if isinstance(func, ast.Attribute):
        return func.attr == "escape" and _last_name(func.value) in {"html", "markupsafe"}
    return isinstance(func, ast.Name) and func.id in escapes


def _escape_names(tree: ast.AST) -> set[str]:
    return {
        alias.asname or alias.name
        for node in _walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module in {"html", "markupsafe"}
        for alias in node.names
        if alias.name == "escape"
    }


def violations_in(tree: ast.AST, relative: str, context: Context | None = None) -> list[str]:
    found: list[tuple[int, str]] = []
    context = context or build_context([tree])

    def report(node: ast.AST, text: str) -> None:
        found.append((node.lineno, text))

    in_reports = relative.startswith("reports/") and relative != REPORT_ENVIRONMENT
    jinja_names = _jinja_names(tree)
    escapes = _escape_names(tree)

    for node in _walk(tree):
        if isinstance(node, ast.ClassDef):
            for method in node.body:
                if not isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)) or method.name != "data":
                    continue
                parameters = [argument.arg for argument in method.args.args + method.args.kwonlyargs]
                decorated = any(_last_name(decorator) == "plain_tooltips" for decorator in method.decorator_list)
                if "role" in parameters and not decorated:
                    report(method, "data() of a model without @plain_tooltips: its shown text needs the marks")
        elif isinstance(node, ast.Assign) and relative != REPORT_ENVIRONMENT:
            if any(isinstance(target, ast.Attribute) and target.attr == "finalize" for target in node.targets):
                report(node, "finalize of a Jinja environment: report_environment() sets it")

    for nodes, facts in _scopes(tree, context):
        # An editable combo box holds what the user types or picks, like an editable field
        combos = facts.names("combo") - facts.editable
        list_widgets = facts.names("list")
        line_edits = facts.names("line") & facts.read_only - facts.read_back
        text_boxes = (facts.names("text") & facts.read_only | facts.names("browser")) - facts.read_back

        for node in nodes:
            if not isinstance(node, ast.Call):
                continue
            name = _called(node)
            target = _last_name(node.func.value) if isinstance(node.func, ast.Attribute) else ""
            jinja_call = (
                isinstance(node.func, ast.Attribute) and _last_name(node.func.value) == "jinja2"
            ) or (isinstance(node.func, ast.Name) and node.func.id in jinja_names)

            if relative != REPORT_ENVIRONMENT and (name in JINJA_FACTORIES or (name in JINJA_TEMPLATES and jinja_call)):
                report(node, f"{name}(): make a report environment with report_environment()")
            elif name == "overlay" and any(item.arg == "finalize" for item in node.keywords):
                report(node, "overlay(finalize=...): report_environment() sets finalize")
            elif in_reports and _is_html_escape(node, escapes):
                report(node, "html.escape() in report code: put a value into HTML with escaped_text()")
            elif name in ITEM_CLASSES:
                texts = _item_texts(node, facts)
                if not all(_is_fixed(text) for text in texts):
                    report(node, f"{name}(): give the item its text with shown_item()")
                elif any(_has_shown_part(text) for text in texts) and getattr(node, "_assigned_to", "") not in facts.stored:
                    report(node, f"{name}() with a text put together from shown_text(): give it the stored text under STORED_TEXT_ROLE")
            elif name in {"QStringListModel", "setStringList"}:
                texts = node.args[-1:] if node.args else []
                if texts and not (_is_fixed(texts[0]) or (isinstance(texts[0], (ast.List, ast.Tuple)) and all(_is_fixed(element) for element in texts[0].elts))):
                    report(node, f"{name}(): the texts of a list model must be written in the code")
            elif name in {"setData", "setItemData"} and isinstance(node.func, ast.Attribute):
                value = _shown_role_value(node)
                if value is not None and not (_is_fixed(value) or (name == "setItemData" and _is_shown(value))):
                    report(node, f"{name}() of a shown role: give the item its text with shown_item()")
            elif name == "setText" and isinstance(node.func, ast.Attribute) and node.args:
                text = node.args[-1]
                if target in facts.names("item") or len(node.args) == 2:
                    # An item, or a tree item: setText(column, text)
                    if not _is_fixed(text):
                        report(node, "setText() of an item: give the item its text with shown_item()")
                elif target in line_edits and not _is_shown(text):
                    report(node, "setText() of a read-only field: the text must go through shown_text()")
            elif name == "setPlainText" and target in text_boxes:
                if not _is_shown(_argument(node, 0), several_lines=True):
                    report(node, "setPlainText() of a read-only text box: the text must go through shown_text(..., several_lines=True)")
            elif name in {"QLineEdit", "QTextBrowser"} and node.args and (len(node.args) == 2 or not isinstance(node.args[0], ast.Name)):
                # QLineEdit(text) of a field that is made read-only; a single
                # name is taken for the parent widget
                assigned = getattr(node, "_assigned_to", "")
                if assigned in line_edits | text_boxes and not _is_shown(node.args[0], several_lines=name == "QTextBrowser"):
                    report(node, f"{name}(): the text of a read-only field must go through shown_text()")
            elif name == "setWindowTitle":
                if target not in facts.names("message_box") and not _is_shown(_argument(node, 0)):
                    report(node, "setWindowTitle(): the title must be a literal or go through shown_text()")
            elif name in {"addTab", "insertTab", "setTabText"} and len(node.args) >= 2:
                if not _is_shown(node.args[-1]):
                    report(node, f"{name}(): the title of the tab must be a literal or go through shown_text()")
            elif name in {"addItem", "insertItem", "setItemText", "addItems", "insertItems"} and target in combos:
                if name in {"addItems", "insertItems"}:
                    texts = node.args[-1:]
                    text = texts[0] if texts else None
                    fine = _is_fixed(text) or (
                        isinstance(text, (ast.List, ast.Tuple)) and all(_is_shown(element) for element in text.elts)
                    ) or (isinstance(text, (ast.ListComp, ast.GeneratorExp)) and _is_shown(text.elt))
                else:
                    arguments = [argument for argument in node.args if not (isinstance(argument, ast.Call) and _called(argument) == "QIcon")]
                    text = arguments[1] if name != "addItem" and len(arguments) > 1 else (arguments[0] if arguments else None)
                    # An item is no text: the name is a list widget at that place (one name for both kinds)
                    fine = text is None or _is_shown(text) or _is_item(text, facts)
                if not fine:
                    report(node, f"QComboBox.{name}(): the text of the entry must be a literal or go through shown_text()")
            elif name in {"addItem", "insertItem", "addItems", "insertItems"} and target in list_widgets:
                text = node.args[-1] if node.args else None
                if name in {"addItems", "insertItems"}:
                    if not (_is_fixed(text) or (isinstance(text, (ast.List, ast.Tuple)) and all(_is_fixed(element) for element in text.elts))):
                        report(node, f"QListWidget.{name}(): give each item its text with shown_item()")
                elif not (_is_item(text, facts) or _is_fixed(text)):
                    report(node, f"QListWidget.{name}(): give the item its text with shown_item()")

    return [f"{relative}:{line}: {text}" for line, text in sorted(set(found))]


def _mark_assignments(tree: ast.AST) -> ast.AST:
    """Note on a call the name it is assigned to (``self.url_bar = QLineEdit(url)``)."""
    for node in _walk(tree):
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(node.value, ast.Call):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names = [_last_name(target) for target in targets]
            node.value._assigned_to = names[0] if names else ""
    return tree


def violations(root: Path) -> list[str]:
    trees = {}
    for path in sorted(root.rglob("*.py")):
        relative = path.relative_to(root).as_posix()
        trees[relative] = _mark_assignments(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
    # The context also knows the classes of the helper module (PlainMessageBox)
    context = build_context(list(trees.values()))
    found: list[str] = []
    for relative, tree in trees.items():
        if relative != HELPER:
            found.extend(violations_in(tree, relative, context))
    return found


def _check(source: str, relative: str = "module.py") -> list[str]:
    return violations_in(_mark_assignments(ast.parse(source)), relative)


# Templates: a value made markup in a template is printed without the marks
MARKUP_FILTERS = {"safe", "e", "escape", "forceescape", "urlize", "xmlattr"}
# The two values that are markup on purpose: the HTML of a report module and
# the text of a section written in the editor
ALLOWED_SAFE = {"module.rendered_html", "section.content"}


def _jinja_expression(node: jinja_nodes.Node) -> str:
    if isinstance(node, jinja_nodes.Name):
        return node.name
    if isinstance(node, jinja_nodes.Getattr):
        return f"{_jinja_expression(node.node)}.{node.attr}"
    return type(node).__name__


def _makes_markup(node: jinja_nodes.Node | None) -> bool:
    """A Jinja expression that gives markup: a markup filter, or a call (a macro, ``caller()``)."""
    return isinstance(node, jinja_nodes.Call) or (isinstance(node, jinja_nodes.Filter) and node.name in MARKUP_FILTERS)


def template_violations(source: str, relative: str) -> list[str]:
    found: list[tuple[int, str]] = []
    tree = report_environment().parse(source)
    for node in tree.find_all((jinja_nodes.Filter, jinja_nodes.Concat, jinja_nodes.EvalContextModifier, jinja_nodes.MarkSafe, jinja_nodes.MarkSafeIfAutoescape)):
        if isinstance(node, jinja_nodes.Filter) and node.name in MARKUP_FILTERS:
            if not (node.name == "safe" and _jinja_expression(node.node) in ALLOWED_SAFE):
                found.append((node.lineno, f"|{node.name} on a value prints it without the marks"))
        elif isinstance(node, jinja_nodes.Filter) and node.name == "map" and any(
            isinstance(argument, jinja_nodes.Const) and argument.value in MARKUP_FILTERS for argument in node.args
        ):
            found.append((node.lineno, "|map with a markup filter prints the values without the marks"))
        elif isinstance(node, jinja_nodes.Filter) and node.name in {"join", "replace"}:
            if any(_makes_markup(argument) for argument in [node.node, *node.args, *(item.value for item in node.kwargs)]):
                found.append((node.lineno, f"|{node.name} with markup prints the values without the marks"))
        elif isinstance(node, jinja_nodes.Concat):
            if any(_makes_markup(part) for part in node.nodes):
                found.append((node.lineno, "~ with markup prints the value without the marks"))
        elif isinstance(node, jinja_nodes.EvalContextModifier):
            found.append((node.lineno, "{% autoescape %}: a report template keeps the autoescape of report_environment()"))
        elif isinstance(node, (jinja_nodes.MarkSafe, jinja_nodes.MarkSafeIfAutoescape)):
            found.append((node.lineno, "a value marked safe prints without the marks"))
    return [f"{relative}:{line}: {text}" for line, text in sorted(set(found))]


def _template_check(source: str) -> list[str]:
    return template_violations(source, "template.html")


def test_no_source_file_shows_a_text_without_the_marks():
    found = violations(SRC)
    assert found == [], "\n".join(found)


def test_the_report_environment_module_exists():
    assert (SRC / REPORT_ENVIRONMENT).is_file()


BAD = {
    "model": "class M:\n    def data(self, index, role):\n        return self.rows[index.row()]",
    "model_other_decorator": "class M:\n    @other\n    def data(self, index, role=Qt.DisplayRole):\n        return 'x'",
    "table_item": "table.setItem(0, 0, QTableWidgetItem(name))",
    "table_item_text": "item = QTableWidgetItem(row['url'])",
    "table_item_shown_text": "item = QTableWidgetItem(shown_text(name))",
    "list_item": "item = QListWidgetItem(name)",
    "list_item_formatted": "item = QListWidgetItem(f'{name} ({count:,})')",
    "standard_item": "item = QStandardItem(name)",
    "tree_item": "item = QTreeWidgetItem([name, str(count)])",
    "item_set_text": "item = QListWidgetItem()\nitem.setText(name)",
    "tree_item_set_text": "node.setText(0, name)",
    "list_add_text": "self.names = QListWidget()\nself.names.addItem(name)",
    "list_add_texts": "self.names = QListWidget()\nself.names.addItems(names)",
    "window_title": "self.setWindowTitle(f'Details - {url}')",
    "window_title_name": "dialog.setWindowTitle(title)",
    "window_title_several_lines": "dialog.setWindowTitle(shown_text(title, several_lines=True))",
    "tab": "tabs.addTab(widget, label)",
    "tab_inserted": "tabs.insertTab(0, widget, label)",
    "tab_text": "tabs.setTabText(0, label)",
    "combo": "self.box = QComboBox()\nself.box.addItem(domain, domain)",
    "combo_icon": "self.box = QComboBox()\nself.box.addItem(QIcon(path), name, name)",
    "combo_items": "box = QComboBox()\nbox.addItems(names)",
    "combo_insert": "box = QComboBox()\nbox.insertItem(0, name, name)",
    "combo_item_text": "box = QComboBox()\nbox.setItemText(0, name)",
    "read_only_field": "field = QLineEdit()\nfield.setReadOnly(True)\nfield.setText(path)",
    "read_only_field_made_with_text": "self.field = QLineEdit(row['path'])\nself.field.setReadOnly(True)",
    "text_box": "box = QTextEdit()\nbox.setReadOnly(True)\nbox.setPlainText(value)",
    "text_box_one_line": "box = QPlainTextEdit()\nbox.setReadOnly(True)\nbox.setPlainText(shown_text(value))",
    "browser": "box = QTextBrowser()\nbox.setPlainText(value)",
    "environment": "env = Environment(loader=FileSystemLoader(path), autoescape=True)",
    "environment_qualified": "env = jinja2.Environment(autoescape=True)",
    "sandboxed_environment": "env = SandboxedEnvironment(autoescape=True)",
    "jinja_template": "import jinja2\ntemplate = jinja2.Template(source)",
    "jinja_template_imported": "from jinja2 import Template\ntemplate = Template(source)",
    "finalize_replaced": "env = report_environment()\nenv.finalize = None",
    "overlay_finalize": "env = report_environment().overlay(finalize=str)",
    "html_escape_in_report_code": ("html_text = f'<div>{html.escape(str(exc))}</div>'", "reports/modules/other/module.py"),
    "escape_imported_in_report_code": ("from markupsafe import escape\nhtml_text = escape(value)", "reports/generator.py"),
    "item_display_role": "item = QTableWidgetItem()\nitem.setData(Qt.DisplayRole, name)",
    "item_edit_role": "item.setData(Qt.ItemDataRole.EditRole, name)",
    "item_display_or_edit_role": "item.setData(Qt.DisplayRole or Qt.EditRole, name)",
    "tree_item_display_role": "node.setData(0, Qt.DisplayRole, name)",
    "standard_item_display_role": "item.setData(name, Qt.DisplayRole)",
    "model_set_data": "model = QStandardItemModel()\nmodel.setData(index, name)",
    "model_set_data_display_role": "model.setData(index, name, Qt.DisplayRole)",
    "string_list_model": "model = QStringListModel(names)",
    "string_list_set": "model.setStringList(names)",
    "tree_item_texts_in_a_name": "values = [name, path]\nitem = QTreeWidgetItem(values)",
    "tree_item_parent_and_texts_in_a_name": "self.tree = QTreeWidget()\nitem = QTreeWidgetItem(self.tree, row_texts)",
    "tree_item_texts_made": "item = QTreeWidgetItem([name for name in names])",
    "item_with_shown_parts_without_stored_text": "item = QListWidgetItem(f'{shown_text(title)}\\n{shown_text(summary)}')",
    "width_without_number_type": "self.setWindowTitle(f'{name:>20}')",
    "width_only": "self.setWindowTitle(f'{name:10}')",
    "empty_format": "self.setWindowTitle(f'{name:}')",
    "precision_only": "self.setWindowTitle(f'{name:.5}')",
    "character_of_a_number": "self.setWindowTitle(f'{code:c}')",
    "conversion_with_format": "self.setWindowTitle(f'{name!s:d}')",
    "combo_of_a_base_class": (
        "class Base:\n    def make(self):\n        self.browser_filter = QComboBox()\n"
        "class Sub(Base):\n    def fill(self, names):\n        for name in names:\n            self.browser_filter.addItem(name, name)"
    ),
    "combo_made_by_a_helper": (
        "class Base:\n    def _add_filter(self, layout) -> QComboBox:\n        return QComboBox()\n"
        "class Sub(Base):\n    def setup(self, layout):\n        self.kind_filter = self._add_filter(layout)\n"
        "    def fill(self, kinds):\n        for kind in kinds:\n            self.kind_filter.addItem(kind, kind)"
    ),
    "combo_as_an_annotated_parameter": "def select(combo: QComboBox, value, label):\n    combo.insertItem(0, label or str(value), value)",
    "combo_of_a_combo_class_of_src": "class FilterBox(QComboBox):\n    pass\nbox = FilterBox()\nbox.addItem(name, name)",
    "combo_editable_in_another_class": (
        "class Dialog:\n    def __init__(self):\n        self.sequence_combo = QComboBox()\n        self.sequence_combo.setEditable(True)\n"
        "class Tab:\n    def __init__(self):\n        self.sequence_combo = QComboBox()\n"
        "    def fill(self, names):\n        for name in names:\n            self.sequence_combo.addItem(name, name)"
    ),
}

GOOD = {
    "model": "class M:\n    @plain_tooltips\n    def data(self, index, role):\n        return self.rows[index.row()]",
    "item_method_without_role": "class I:\n    def data(self, column):\n        return 1",
    "table_item": "table.setItem(0, 0, shown_item(QTableWidgetItem(), name))",
    "table_item_literal": "item = QTableWidgetItem('—')",
    "table_item_number": "item = QTableWidgetItem(f'{size:.2f} GB')",
    "table_item_empty": "item = QTableWidgetItem()",
    "tree_item": "item = shown_item(QTreeWidgetItem(), name, str(count))",
    "item_set_text": "item = QListWidgetItem()\nshown_item(item, name)",
    "list_add_item": "self.names = QListWidget()\nitem = shown_item(QListWidgetItem(), name)\nself.names.addItem(item)",
    "list_add_made_item": "self.names = QListWidget()\nself.names.addItem(shown_item(QListWidgetItem(), name))",
    "list_add_literal": "self.names = QListWidget()\nself.names.addItem('All')",
    "window_title": "self.setWindowTitle(shown_text(f'Details - {url}'))",
    "window_title_literal": "self.setWindowTitle('History Details')",
    "window_title_count": "self.setWindowTitle(f'Tag {len(ids)} keys')",
    "window_title_of_a_plain_message_box": "box = PlainMessageBox(self)\nbox.setWindowTitle(title)",
    "item_added_to_a_name_that_is_also_a_combo": (
        "widget = QComboBox()\nwidget = QListWidget()\nitem = shown_item(QListWidgetItem(), label)\nwidget.addItem(item)"
    ),
    "tab": "tabs.addTab(widget, shown_text(label))",
    "tab_count": "tabs.setTabText(0, f'Images ({count:,})')",
    "combo": "self.box = QComboBox()\nself.box.addItem(shown_text(domain), domain)",
    "combo_literal": "self.box = QComboBox()\nself.box.addItem('All', None)",
    "combo_items_constant": "box = QComboBox()\nbox.addItems(self.CATEGORIES)",
    "combo_items_literal": "box = QComboBox()\nbox.addItems(['KB', 'MB'])",
    "combo_items_shown": "box = QComboBox()\nbox.addItems([shown_text(name) for name in names])",
    "editable_combo": "box = QComboBox()\nbox.setEditable(True)\nbox.addItem(name)",
    "other_add_item": "menu.addItem(name)",
    "read_only_field": "field = QLineEdit()\nfield.setReadOnly(True)\nfield.setText(shown_text(path))",
    "read_only_field_read_back": "field = QLineEdit()\nfield.setReadOnly(True)\nfield.setText(path)\nsave(field.text())",
    "editable_field": "field = QLineEdit()\nfield.setText(path)",
    "text_box": "box = QTextEdit()\nbox.setReadOnly(True)\nbox.setPlainText(shown_text(value, several_lines=True))",
    "editable_text_box": "box = QTextEdit()\nbox.setPlainText(notes)",
    "environment": "env = report_environment(FileSystemLoader(path))",
    "escaped_text_in_report_code": ("html_text = f'<div>{escaped_text(exc)}</div>'", "reports/modules/other/module.py"),
    "html_escape_outside_report_code": ("text = html.escape(value)", "app/features/other/tab.py"),
    "other_template_class": "from string import Template\ntemplate = Template(source)",
    "item_user_role": "item.setData(Qt.UserRole, row_id)",
    "item_stored_text_role": "item.setData(STORED_TEXT_ROLE, name)",
    "item_role_in_a_name": "item.setData(role, value)",
    "standard_item_user_role": "item.setData(download, Qt.UserRole)",
    "model_check_state": "model.setData(index, new_state, Qt.CheckStateRole)",
    "model_display_role_literal": "model.setData(index, 'All', Qt.DisplayRole)",
    "combo_tooltip_of_an_entry": "combo.setItemData(1, 'Files with at least one tag', Qt.ToolTipRole)",
    "string_list_model_literal": "model = QStringListModel(['KB', 'MB'])",
    "tree_item_of_a_parent": "self.tree = QTreeWidget()\nitem = QTreeWidgetItem(self.tree)",
    "tree_item_of_an_item_parent": "top = shown_item(QTreeWidgetItem(), name)\nchild = QTreeWidgetItem(top)",
    "tree_item_literal_texts": "item = QTreeWidgetItem(['Name', 'Value'])",
    "item_with_shown_parts_and_stored_text": (
        "item = QListWidgetItem(f'{shown_text(title)}\\n{shown_text(summary)}')\nitem.setData(STORED_TEXT_ROLE, f'{title}\\n{summary}')"
    ),
    "number_with_type": "self.setWindowTitle(f'Available ({available:d})')",
    "number_with_grouping": "self.setWindowTitle(f'{count:,} rows')",
    "number_with_precision_and_type": "self.setWindowTitle(f'{size:>8.2f} GB')",
    "combo_of_a_base_class_shown": (
        "class Base:\n    def make(self):\n        self.browser_filter = QComboBox()\n"
        "class Sub(Base):\n    def fill(self, names):\n        for name in names:\n            self.browser_filter.addItem(shown_text(name), name)"
    ),
    "combo_editable_in_its_class": (
        "class Dialog:\n    def __init__(self):\n        self.sequence_combo = QComboBox()\n        self.sequence_combo.setEditable(True)\n"
        "    def fill(self, names):\n        for name in names:\n            self.sequence_combo.addItem(name)"
    ),
    "combo_editable_in_a_base_class": (
        "class Base:\n    def __init__(self):\n        self.box = QComboBox()\n        self.box.setEditable(True)\n"
        "class Sub(Base):\n    def fill(self, names):\n        self.box.addItems(names)"
    ),
}


def _sample(sample: str | tuple[str, str]) -> list[str]:
    source, relative = sample if isinstance(sample, tuple) else (sample, "module.py")
    return _check(source, relative)


@pytest.mark.parametrize("name", sorted(BAD))
def test_the_scan_finds_what_it_looks_for(name):
    assert _sample(BAD[name]), name


@pytest.mark.parametrize("name", sorted(GOOD))
def test_the_scan_accepts_what_the_rule_allows(name):
    assert _sample(GOOD[name]) == [], name


def test_a_combo_made_in_a_base_class_of_another_module_is_known():
    base = ast.parse("class Base:\n    def _add_filter(self, layout) -> QComboBox:\n        return QComboBox()\n")
    sub = _mark_assignments(ast.parse(
        "class Sub(Base):\n    def setup(self, layout):\n        self.browser_filter = self._add_filter(layout)\n"
        "    def fill(self, names):\n        for name in names:\n            self.browser_filter.addItem(name, name)\n"
    ))
    context = build_context([base, sub])

    assert violations_in(sub, "sub.py", context) == [
        "sub.py:6: QComboBox.addItem(): the text of the entry must be a literal or go through shown_text()"
    ]


def test_no_report_template_prints_a_value_without_the_marks():
    found = []
    templates = sorted((SRC / "reports").rglob("*.html"))
    assert templates
    for path in templates:
        found.extend(template_violations(path.read_text(encoding="utf-8"), path.relative_to(SRC).as_posix()))
    assert found == [], "\n".join(found)


TEMPLATE_BAD = {
    "safe": "{{ entry.url | safe }}",
    "e": "{{ entry.url | e }}",
    "escape": "{{ entry.url|escape }}",
    "forceescape": "{{ entry.url | forceescape }}",
    "urlize": "{{ entry.url | urlize }}",
    "xmlattr": "<a{{ attributes | xmlattr }}>",
    "safe_of_another_module_value": "{{ module.title | safe }}",
    "safe_in_a_set": "{% set link = entry.url | safe %}{{ link }}",
    "filter_block": "{% filter safe %}{{ entry.url }}{% endfilter %}",
    "concat_with_markup": "{{ '<b>'|safe ~ entry.url }}",
    "concat_with_a_macro": "{% macro b() %}<b>{% endmacro %}{{ b() ~ entry.url }}",
    "join_with_markup": "{{ names | join('<br>'|safe) }}",
    "replace_with_markup": "{{ entry.notes | replace('\\n', '<br>'|safe) }}",
    "autoescape_off": "{% autoescape false %}{{ entry.url }}{% endautoescape %}",
    "map_escape_joined": "{{ l|map('e')|join(', ') }}",
    "map_safe_first": "{{ l|map('safe')|first }}",
}

TEMPLATE_GOOD = {
    "value": "{{ entry.url }}",
    "default": "{{ t.results | default('Results') }}",
    "module_output": "{{ module.rendered_html | safe }}",
    "section_text": "{{ section.content | safe }}",
    "join_with_text": "{{ names | join(', ') }}",
    "replace_with_text": "{{ entry.time | replace(' ', '\\n') }}",
    "concat_of_texts": "{{ 'row-' ~ loop.index }}",
    "map_attribute": "{{ entries|map(attribute='name')|join(', ') }}",
    "macro_call": "{% macro cell(value) %}<td>{{ value }}</td>{% endmacro %}{{ cell(entry.url) }}",
}


@pytest.mark.parametrize("name", sorted(TEMPLATE_BAD))
def test_the_template_scan_finds_a_value_made_markup(name):
    assert _template_check(TEMPLATE_BAD[name]), name


@pytest.mark.parametrize("name", sorted(TEMPLATE_GOOD))
def test_the_template_scan_accepts_what_the_rule_allows(name):
    assert _template_check(TEMPLATE_GOOD[name]) == [], name


def test_an_environment_is_accepted_only_in_the_report_environment_module():
    source = "env = Environment(loader=loader, autoescape=True, finalize=printed_value)"

    assert _check(source, REPORT_ENVIRONMENT) == []
    assert _check(source, "reports/modules/other/module.py")


# A copy of the source with the rule taken away at one place of each kind:
# the scan must name that place (and only places of the copy that changed)
TAKEN_AWAY = {
    "model": (
        "app/common/qt_models/base_model.py",
        "    @plain_tooltips\n    def data(",
        "    def data(",
    ),
    "item": (
        "app/common/dialogs/case.py",
        "type_item = shown_item(QTableWidgetItem(), part['description'])",
        "type_item = QTableWidgetItem(part['description'])",
    ),
    "field": (
        "app/common/dialogs/sandbox_browser.py",
        "self.url_bar.setText(shown_text(self.url))",
        "self.url_bar.setText(self.url)",
    ),
    "text_box": (
        "app/features/browser_inventory/history/dialog.py",
        "url_text.setPlainText(shown_text(self.row_data.get(\"url\", \"\"), several_lines=True))",
        "url_text.setPlainText(self.row_data.get(\"url\", \"\"))",
    ),
    "window_title": (
        "app/common/dialogs/progress.py",
        "self.setWindowTitle(shown_text(title))",
        "self.setWindowTitle(title)",
    ),
    "combo": (
        "app/features/downloads/subtab_files.py",
        "self.domain_filter.addItem(shown_text(domain), domain)",
        "self.domain_filter.addItem(domain, domain)",
    ),
    "report": (
        "reports/modules/bookmarks/module.py",
        "env = report_environment(FileSystemLoader(template_dir))",
        "env = Environment(loader=FileSystemLoader(template_dir), autoescape=True)",
    ),
    "report_error_text": (
        "reports/modules/bookmarks/module.py",
        "{escaped_text(e)}",
        "{html.escape(str(e))}",
    ),
    "browser_filter_helper": (
        "app/features/browser_inventory/_base.py",
        "combo.addItem(shown_text(browser.capitalize()), browser)",
        "combo.addItem(browser.capitalize(), browser)",
    ),
    "browser_filter": (
        "app/features/browser_inventory/bookmarks/widget.py",
        "self._add_browser_options(self.browser_filter, self._model.get_available_browsers())",
        "for b in self._model.get_available_browsers():\n            self.browser_filter.addItem(b, b)",
        # The combo is made by a method of the base class, in another module
        ["app/features/browser_inventory/_base.py"],
    ),
    "combo_parameter": (
        "app/features/file_list/tab.py",
        "combo.insertItem(index, shown_text(label or str(value)), value)",
        "combo.insertItem(index, label or str(value), value)",
    ),
    "combo_of_a_class_without_editable": (
        "app/features/screenshots/tab.py",
        "self.sequence_combo.addItem(shown_text(seq), seq)",
        "self.sequence_combo.addItem(seq, seq)",
    ),
    "two_lines_without_stored_text": (
        "reports/ui/section_editor.py",
        "            item.setData(STORED_TEXT_ROLE, f\"{name}\\n    {summary}\")\n",
        "",
    ),
}


@pytest.mark.parametrize("kind", sorted(TAKEN_AWAY))
def test_the_scan_fails_when_the_rule_is_taken_away_at_a_place(kind, tmp_path):
    relative, with_rule, without_rule, *others = TAKEN_AWAY[kind]
    source = (SRC / relative).read_text(encoding="utf-8")
    assert source.count(with_rule) == 1, f"{relative} no longer has {with_rule!r}"
    for other in [relative, *(others[0] if others else [])]:
        copy = tmp_path / "src" / other
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(SRC / other, copy)
    (tmp_path / "src" / relative).write_text(source.replace(with_rule, without_rule), encoding="utf-8")

    found = violations(tmp_path / "src")

    assert len(found) == 1 and found[0].startswith(f"{relative}:"), found


def test_the_copies_of_the_scan_are_clean_with_the_rule(tmp_path):
    """The files that TAKEN_AWAY copies give no finding as they are: the finding above is the place taken away."""
    files = {relative for relative, *_rest in TAKEN_AWAY.values()}
    files |= {other for _r, _w, _wo, *others in TAKEN_AWAY.values() for other in (others[0] if others else [])}
    for relative in files:
        copy = tmp_path / "src" / relative
        copy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(SRC / relative, copy)

    assert violations(tmp_path / "src") == []
