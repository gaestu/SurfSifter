"""
Text in the user interface is plain text: a scan of the source code.

The rule is in ``extractors/_shared/gui_text.py``. Qt guesses the format of a
text in a label, a message box, a tooltip, a progress dialog and in
``QTextEdit.append``; a text from an evidence that looks like markup would be
rendered. This scan reads every source file and names each place that hands
such a widget a text in another way than the rule allows. It also names a ``plain_text()`` in a
place that shows a text as it is anyway (a ``PlainLabel``, the informative
text of a ``PlainMessageBox``), where the wrapper itself would be shown.

What the scan does not see:

- a ``QTextEdit`` that is not made in the module that fills it, or that is
  kept under another name than the one it was made with (``append`` and
  ``setText`` are found by the name of the variable or attribute);
- a text given to the constructor of a ``QTextEdit`` or ``QTextBrowser``;
- a ``data`` method that hands tooltips on from another function without
  naming ``ToolTipRole`` itself;
- a row of a form layout whose label is made in another module (Qt makes a
  label of a text given to ``addRow``; the label must be a literal, a
  ``PlainLabel`` or a ``RichLabel``);
- a page shown in a web view;
- widgets that Qt makes itself.
"""
from __future__ import annotations

import ast
import string
from pathlib import Path

SRC = Path(__file__).resolve().parents[2] / "src"

# The only module that may use the Qt classes and settings directly
HELPER = "extractors/_shared/gui_text.py"

# setHtml with a text that is rich text by its purpose: file -> why
RICH_TEXT_BY_PURPOSE = {
    "reports/ui/section_card.py": "the text of a report section, written by the investigator in the rich text editor",
    "reports/ui/section_editor.py": "the rich text editor of a report section",
}

MESSAGE_BOX_FUNCTIONS = {"information", "warning", "critical", "question", "about"}
INPUT_DIALOG_FUNCTIONS = {"getText", "getMultiLineText", "getItem", "getInt", "getDouble"}
TEXT_BOXES = {"QTextEdit", "QTextBrowser"}
LABELS = {"PlainLabel", "RichLabel"}
# These show a text as it is: the wrapper that plain_text() puts around a text would be shown
PLAIN_ALREADY = {
    "PlainLabel",
    "PlainMessageBox",
    "appendPlainText",
    "insertPlainText",
    "setDetailedText",
    "setInformativeText",
    "setPlainText",
    "setWindowTitle",
}
MODEL_METHODS = {"data", "headerData"}


def _called(node: ast.Call) -> str:
    func = node.func
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return ""


def _owner(node: ast.Call) -> str:
    """The last name before the called attribute: ``QMessageBox`` in ``QtWidgets.QMessageBox.warning()``."""
    func = node.func
    if isinstance(func, ast.Attribute):
        value = func.value
        if isinstance(value, ast.Attribute):
            return value.attr
        if isinstance(value, ast.Name):
            return value.id
    return ""


def _is_literal(node: ast.AST | None) -> bool:
    """A text written in the code."""
    if node is None:
        return True
    if isinstance(node, ast.Constant):
        return isinstance(node.value, str) or node.value is None
    if isinstance(node, ast.JoinedStr):
        return all(isinstance(value, ast.Constant) for value in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return _is_literal(node.left) and _is_literal(node.right)
    if isinstance(node, ast.IfExp):
        return _is_literal(node.body) and _is_literal(node.orelse)
    if isinstance(node, ast.Call) and _called(node) == "tr" and len(node.args) == 1:
        return _is_literal(node.args[0])
    return False


def _literal_text(node: ast.AST) -> str:
    """The text of a literal without a condition; '' if it is not one."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(value.value for value in node.values if isinstance(value, ast.Constant))
    if isinstance(node, ast.BinOp):
        return _literal_text(node.left) + _literal_text(node.right)
    return ""


def _is_template(node: ast.AST | None) -> bool:
    """
    A template for ``markup()``: written in the code, its places only ``{}``, ``{0}`` or ``{name}``.

    A place with a format (``{:.5}``), a conversion or a part of a value
    (``{0[1]}``, ``{0.name}``) would work on the escaped text and could cut
    ``&amp;`` in two.
    """
    if node is None or not _is_literal(node) or isinstance(node, (ast.IfExp, ast.Call)):
        return False
    try:
        places = list(string.Formatter().parse(_literal_text(node)))
    except ValueError:
        return False
    return all(
        name is None or (not spec and conversion is None and (name == "" or name.isdigit() or name.isidentifier()))
        for _text, name, spec, conversion in places
    )


def _is_markup(node: ast.AST | None) -> bool:
    """Text made by ``markup()`` or by the ``join`` of a ``markup()``."""
    if isinstance(node, ast.IfExp):
        return _is_markup(node.body) and _is_markup(node.orelse)
    if not isinstance(node, ast.Call):
        return False
    if isinstance(node.func, ast.Name) and node.func.id == "markup":
        return True
    return (
        isinstance(node.func, ast.Attribute)
        and node.func.attr == "join"
        and isinstance(node.func.value, ast.Call)
        and _is_markup(node.func.value)
    )


def _is_plain(node: ast.AST | None) -> bool:
    """A text that a widget which guesses the format shows as what it is: a literal or ``plain_text()``."""
    if _is_literal(node):
        return True
    if isinstance(node, ast.IfExp):
        return _is_plain(node.body) and _is_plain(node.orelse)
    return isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "plain_text"


def _has_plain_text(node: ast.Call) -> bool:
    arguments = list(node.args) + [item.value for item in node.keywords]
    return any(
        isinstance(part, ast.Call) and isinstance(part.func, ast.Name) and part.func.id == "plain_text"
        for argument in arguments
        for part in ast.walk(argument)
    )


def _argument(node: ast.Call, position: int, keyword: str = "") -> ast.AST | None:
    if len(node.args) > position:
        return node.args[position]
    for item in node.keywords:
        if keyword and item.arg == keyword:
            return item.value
    return None


def _mentions(node: ast.AST, name: str) -> bool:
    return any(
        (isinstance(part, ast.Attribute) and part.attr == name) or (isinstance(part, ast.Name) and part.id == name)
        for part in ast.walk(node)
    )


def _last_name(node: ast.AST) -> str:
    """``log`` for ``self.log``, ``logs`` for ``self.logs[key]``."""
    while isinstance(node, ast.Subscript):
        node = node.value
    if isinstance(node, ast.Attribute):
        return node.attr
    if isinstance(node, ast.Name):
        return node.id
    return ""


def _names_of(tree: ast.AST, classes: set[str]) -> set[str]:
    """Names of the module that hold an object of one of the classes, also through one more name."""
    names: set[str] = set()
    assignments = [node for node in ast.walk(tree) if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value]
    for _ in range(3):
        for node in assignments:
            value = node.value
            made = isinstance(value, ast.Call) and _called(value) in classes
            passed_on = isinstance(value, (ast.Name, ast.Attribute)) and _last_name(value) in names
            if made or passed_on:
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                names.update(filter(None, (_last_name(target) for target in targets)))
    return names


def violations_in(tree: ast.AST, relative: str) -> list[str]:
    found: list[tuple[int, str]] = []

    def report(node: ast.AST, text: str) -> None:
        found.append((node.lineno, text))

    text_boxes = _names_of(tree, TEXT_BOXES)
    labels = _names_of(tree, LABELS)

    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            for base in node.bases:
                if _last_name(base) in {"QLabel", "QMessageBox"}:
                    report(node, f"class {node.name} derives from {_last_name(base)}: use the classes of gui_text")

        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in MODEL_METHODS:
            decorated = any(_last_name(decorator) == "plain_tooltips" for decorator in node.decorator_list)
            if _mentions(node, "ToolTipRole") and not decorated:
                report(node, f"{node.name}() answers ToolTipRole without @plain_tooltips")

        if not isinstance(node, ast.Call):
            continue
        name = _called(node)
        owner = _owner(node)

        if name in PLAIN_ALREADY and _has_plain_text(node):
            report(node, f"{name}() shows its text as it is: plain_text() would add markup to it")
        elif name == "QLabel":
            report(node, "QLabel(): use PlainLabel (or RichLabel with markup())")
        elif name == "QMessageBox":
            report(node, "QMessageBox(): use PlainMessageBox")
        elif name == "QErrorMessage":
            report(node, "QErrorMessage(): its text is read as rich text; use a message box with plain_text()")
        elif name == "setTextFormat":
            report(node, "setTextFormat(): the classes of gui_text set the format")
        elif name == "Markup":
            report(node, "Markup(): only markup() makes one")
        elif name == "markup" and isinstance(node.func, ast.Name):
            if not _is_template(_argument(node, 0, "template")):
                report(node, "markup(): the template must be a text written in the code, with places {}, {0} or {name} only")
        elif name == "RichLabel":
            text = _argument(node, 0, "text")
            if text is not None and not _is_markup(text):
                report(node, "RichLabel(): the text must be made by markup()")
        elif name in MESSAGE_BOX_FUNCTIONS and owner.endswith("MessageBox"):
            if not _is_plain(_argument(node, 2, "text")):
                report(node, f"QMessageBox.{name}(): the text must be a literal or go through plain_text()")
        elif name in INPUT_DIALOG_FUNCTIONS and owner == "QInputDialog":
            if not _is_plain(_argument(node, 2, "label")):
                report(node, f"QInputDialog.{name}(): the label must be a literal or go through plain_text()")
        elif name == "QProgressDialog":
            # QProgressDialog(parent) has no text; the form with a label has four arguments or more
            label = node.args[0] if len(node.args) > 1 else _argument(node, len(node.args), "labelText")
            if not _is_plain(label):
                report(node, "QProgressDialog(): the label must be a literal or go through plain_text()")
        elif name in {"setLabelText", "setWhatsThis"}:
            if not _is_plain(_argument(node, 0)):
                report(node, f"{name}(): the text must be a literal or go through plain_text()")
        elif name == "setToolTip":
            if node.args and not _is_plain(node.args[-1]):
                report(node, "setToolTip(): the text must be a literal or go through plain_text()")
        elif name in {"setTabToolTip", "setItemToolTip", "showText"}:
            if name != "showText" or owner == "QToolTip":
                if not _is_plain(_argument(node, 1)):
                    report(node, f"{name}(): the text must be a literal or go through plain_text()")
        elif name in {"setItemData", "setData"} and any(_mentions(arg, "ToolTipRole") for arg in node.args):
            values = [arg for arg in node.args if not _mentions(arg, "ToolTipRole")]
            # setItemData(index, text, role), setData(index, text, role), setData(column, role, text), setData(role, text)
            text = values[-1] if values else None
            if not _is_plain(text):
                report(node, f"{name}() with ToolTipRole: the text must be a literal or go through plain_text()")
        elif name in {"setHtml", "insertHtml", "setMarkdown"}:
            if relative not in RICH_TEXT_BY_PURPOSE and not _is_markup(_argument(node, 0)):
                report(node, f"{name}(): the text must be made by markup()")
        elif name in {"addRow", "insertRow"} and len(node.args) == (2 if name == "addRow" else 3):
            # A form layout makes a label of a text; the label guesses the format
            label = node.args[-2]
            is_label = (isinstance(label, ast.Call) and _called(label) in LABELS) or (
                isinstance(label, (ast.Name, ast.Attribute)) and _last_name(label) in labels
            )
            if not is_label and not _is_literal(label):
                report(node, f"{name}(): the label of the row must be a literal, a PlainLabel or a RichLabel")
        elif name in {"append", "setText"} and isinstance(node.func, ast.Attribute):
            if _last_name(node.func.value) in text_boxes and not _is_plain(_argument(node, 0)):
                report(node, f"{name}() on a text box: the text must be a literal or go through plain_text()")

    return [f"{relative}:{line}: {text}" for line, text in sorted(found)]


def violations(root: Path) -> list[str]:
    found: list[str] = []
    for path in sorted(root.rglob("*.py")):
        relative = path.relative_to(root).as_posix()
        if relative == HELPER:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        found.extend(violations_in(tree, relative))
    return found


def test_no_source_file_hands_a_widget_text_that_qt_may_read_as_markup():
    found = violations(SRC)
    assert found == [], "\n".join(found)


def test_the_files_with_rich_text_by_purpose_exist():
    for relative in RICH_TEXT_BY_PURPOSE:
        assert (SRC / relative).is_file(), relative


BAD = {
    "label": "x = QLabel(name)",
    "label_literal": "x = QLabel('Name:')",
    "label_class": "class Mine(QLabel):\n    pass",
    "format": "x.setTextFormat(Qt.RichText)",
    "box": "x = QMessageBox(self)",
    "box_qualified": "x = QtWidgets.QMessageBox(self)",
    "static": "QMessageBox.warning(self, 'Title', f'Failed: {error}')",
    "static_keyword": "QMessageBox.warning(self, 'Title', text=error)",
    "static_qualified": "QtWidgets.QMessageBox.critical(self, 'Title', str(error))",
    "static_concatenated": "QMessageBox.information(self, 'Title', 'Failed: ' + plain_text(error))",
    "static_of_the_plain_class": "PlainMessageBox.question(self, 'Title', message)",
    "input": "QInputDialog.getText(self, 'Title', f'Type {case_id}')",
    "progress": "QProgressDialog(f'Reading {name}', 'Cancel', 0, 10, self)",
    "progress_label": "progress.setLabelText(f'Reading {name}')",
    "informative": "box.setInformativeText(plain_text(details))",
    "plain_label_wrapped": "x = PlainLabel(plain_text(name))",
    "plain_box_wrapped": "x = PlainMessageBox(QMessageBox.Warning, 'Title', plain_text(error))",
    "plain_box_set": "log.setPlainText(plain_text(message))",
    "tooltip_markup": "button.setToolTip(markup('<b>{}</b>', name))",
    "tooltip_markup_joined": "button.setToolTip(markup('<br>').join(lines))",
    "tooltip": "button.setToolTip(path)",
    "tooltip_of_an_item": "item.setToolTip(0, f'Tag: {tag}')",
    "tooltip_shown": "QToolTip.showText(pos, text)",
    "tab_tooltip": "tabs.setTabToolTip(1, path)",
    "item_data": "combo.setItemData(1, name, Qt.ToolTipRole)",
    "item_role_data": "item.setData(0, Qt.ToolTipRole, name)",
    "model": "class M:\n    def data(self, index, role):\n        if role == Qt.ToolTipRole:\n            return self.row['url']",
    "model_header": "class M:\n    def headerData(self, section, orientation, role):\n        if role in (Qt.DisplayRole, Qt.ItemDataRole.ToolTipRole):\n            return self.names[section]",
    "html": "view.setHtml('<br>'.join(lines))",
    "html_formatted": "view.setHtml(f'<b>{name}</b>')",
    "html_inserted": "view.insertHtml(text)",
    "markdown": "view.setMarkdown(text)",
    "text_box": "class W:\n    def build(self):\n        self.log = QTextEdit()\n    def add(self, line):\n        self.log.append(line)",
    "text_box_set": "log = QTextEdit()\nlog.setText(message)",
    "text_box_browser": "log = QTextBrowser(self)\nlog.append(message)",
    "text_box_in_a_dict": "box = QTextEdit()\nself.logs[key] = box\nself.logs[key].append(message)",
    "markup_template": "x = markup(f'<b>{name}</b>')",
    "markup_template_name": "x = markup(template, name)",
    "markup_class": "x = Markup(name)",
    "markup_template_choice": "x = markup('<b>{}</b>' if bold else template, name)",
    "markup_place_with_format": "x = markup('<b>{:.5}</b>', name)",
    "markup_place_with_conversion": "x = markup('<b>{!r}</b>', name)",
    "markup_place_with_index": "x = markup('<b>{0[1]}</b>', names)",
    "markup_place_with_attribute": "x = markup('<b>{row.name}</b>', row=row)",
    "markup_without_template": "x = markup()",
    "rich_label": "x = RichLabel(f'<b>{name}</b>')",
    "rich_label_literal": "x = RichLabel('<b>Name</b>')",
    "error_message": "QErrorMessage(self).showMessage(text)",
    "form_row": "form.addRow(f'{name}:', field)",
    "form_row_name": "for title, key in ROWS:\n    form.addRow(title, PlainLabel(row[key]))",
    "form_row_inserted": "form.insertRow(0, title, field)",
}

GOOD = {
    "label": "x = PlainLabel(name)",
    "rich_label": "x = RichLabel(markup('<b>{}</b>', name))",
    "rich_label_empty": "x = RichLabel()",
    "markup_named_place": "x = markup('<b>{name}</b> ({count})', name=name, count=count)",
    "markup_numbered_place": "x = markup('<b>{0}</b> ({1})', name, count)",
    "markup_parts": "x = markup('<p>{}</p>' '<p>{}</p>' + '<hr>', first, second)",
    "markup_without_place": "x = markup('<b>Name</b>')",
    "rich_label_joined": "x = RichLabel(markup('<br>').join(lines))",
    "box": "x = PlainMessageBox(self)",
    "static_literal": "QMessageBox.warning(self, 'Title', 'Nothing is selected.')",
    "static_literal_parts": "QMessageBox.warning(self, 'Title', 'Nothing is selected.\\n\\n' 'Select a row.' + ' Then retry.')",
    "static_plain": "QMessageBox.warning(self, 'Title', plain_text(f'Failed: {error}'))",
    "static_choice": "QMessageBox.warning(self, 'Title', 'One' if single else plain_text(names))",
    "static_translated": "QMessageBox.warning(self, self.tr('Title'), self.tr('Nothing is selected.'))",
    "input": "QInputDialog.getText(self, 'Title', plain_text(f'Type {case_id}'), text=name)",
    "progress": "QProgressDialog(plain_text(f'Reading {name}'), 'Cancel', 0, 10, self)",
    "progress_empty": "QProgressDialog(self)",
    "progress_label": "progress.setLabelText(plain_text(f'Reading {name}'))",
    "tooltip": "button.setToolTip(plain_text(path))",
    "tooltip_literal": "button.setToolTip('Open the folder')",
    "tooltip_markup": "button.setToolTip(plain_text(markup('<b>{}</b>', name)))",
    "tooltip_literal_markup": "button.setToolTip('<b>Open</b> the folder')",
    "informative": "box.setInformativeText(details)",
    "tooltip_of_an_item": "item.setToolTip(0, plain_text(f'Tag: {tag}'))",
    "item_data": "combo.setItemData(1, 'Rows without a tag', Qt.ToolTipRole)",
    "item_data_other_role": "combo.setItemData(1, name, Qt.UserRole)",
    "model": "class M:\n    @plain_tooltips\n    def data(self, index, role):\n        if role == Qt.ToolTipRole:\n            return self.row['url']",
    "model_without_tooltips": "class M:\n    def data(self, index, role):\n        if role == Qt.DisplayRole:\n            return self.row['url']",
    "html": "view.setHtml(markup('<br>').join(lines))",
    "html_template": "view.setHtml(markup('<b>{}</b>', name))",
    "plain_box": "log = QTextEdit()\nlog.setPlainText(message)",
    "text_box": "log = QTextEdit()\nlog.append(plain_text(message))",
    "text_box_literal": "log = QTextEdit()\nlog.append('Started')",
    "list": "lines = []\nlines.append(message)",
    "line_edit": "name = QLineEdit()\nname.setText(value)",
    "status_bar": "self.statusBar().showMessage(text)",
    "form_row": "form.addRow('Name:', field)",
    "form_row_label": "form.addRow(PlainLabel(title), field)",
    "form_row_label_name": "title = PlainLabel(name)\nform.addRow(title, field)",
    "form_row_rich_label": "self.title = RichLabel(markup('<b>{}</b>', name))\nform.addRow(self.title, field)",
    "form_row_one_widget": "form.addRow(widget)",
    "table_row": "table.insertRow(row)",
}


def test_the_scan_finds_what_it_looks_for():
    for name, source in BAD.items():
        assert violations_in(ast.parse(source), "module.py"), name


def test_the_scan_accepts_what_the_rule_allows():
    for name, source in GOOD.items():
        assert violations_in(ast.parse(source), "module.py") == [], name


def test_rich_text_by_purpose_is_accepted_only_in_its_file():
    source = ast.parse("view.setHtml(content)")

    assert violations_in(source, "reports/ui/section_card.py") == []
    assert violations_in(source, "reports/ui/other.py")
