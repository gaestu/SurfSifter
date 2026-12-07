"""Adding a folder as evidence (issue #146).

**Add Folder** opens a form of its own, beside **Add Evidence** for images.

The form:

- the evidence name is the folder name until the user edits it; a name that
  gives the folder name of an evidence the case has is refused;
- refused folders: none, not a folder, the case folder, a folder that holds
  it, the case's ``evidences`` and ``logs`` folders, also when they are
  reached by another path (compared by the identity of the folder);
- refused names: a name of the case, a name Windows reserves, a name with a
  character that cannot be shown;
- the file times checkbox is unchecked by default;
- a folder that can be written to, or of which that is not known, shows a
  warning and can be added; a folder on a read-only file system shows none.

The main window, with a real case:

- the evidence is recorded once, with the chosen name, the folder as source
  and no size; the choices and the folder the path resolves to are kept in
  the evidence database and in the case audit log;
- the file list is made by the folder walk, without SleuthKit, with or
  without file times as chosen;
- Cancel records nothing;
- a partial list (an unreadable folder) is reported with what could not be
  read;
- options that cannot be stored are reported, and the list has no times;
- with the automatic file list switched off, nothing is listed.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
from pathlib import Path
from typing import List

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, Qt, QThreadPool
from PySide6.QtWidgets import QDialog, QFileDialog, QLabel, QMessageBox

import app.main as main_module
import extractors.system.file_list.extractor as extractor_module
import extractors.system.file_list.sleuthkit_utils as sleuthkit_utils
from app.common.dialogs import AddFolderEvidenceDialog
from app.common.dialogs import add_folder_evidence as dialog_module
from app.common.dialogs.add_folder_evidence import (
    MAX_LABEL_LENGTH,
    folder_problem,
    is_writable,
    label_problem,
)
from app.features.urls import UrlsTab
from core.database import get_folder_evidence_options, slugify_label
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 20000
CODE_ROOT = Path(__file__).resolve().parents[3]
MTIME = 1_500_000_000  # 2017-07-14T02:40:00Z

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="POSIX permissions")
not_root = pytest.mark.skipif(
    hasattr(os, "geteuid") and os.geteuid() == 0, reason="root reads and writes every folder"
)


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


def make_folder(root: Path) -> Path:
    for rel_path in (
        "Users/alice/AppData/Local/Google/Chrome/User Data/Default/History",
        "Users/alice/NTUSER.DAT",
        "notes.txt",
    ):
        path = root / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"content")
        os.utime(path, (MTIME, MTIME))
    return root


# ---------------------------------------------------------------------------
# The checks of the form
# ---------------------------------------------------------------------------

@pytest.fixture
def case_folder(tmp_path) -> Path:
    folder = tmp_path / "cases" / "CASE-1"
    (folder / "evidences" / "disk").mkdir(parents=True)
    (folder / "logs").mkdir()
    (folder / "mounted").mkdir()
    return folder


def test_folder_problem(case_folder, tmp_path):
    good = make_folder(tmp_path / "Mounted Image")
    a_file = good / "notes.txt"

    assert folder_problem(str(good), case_folder) is None
    assert folder_problem(str(good) + os.sep, case_folder) is None
    # A folder inside the case folder that the application does not write to
    assert folder_problem(str(case_folder / "mounted"), case_folder) is None
    assert folder_problem(str(good), None) is None

    assert folder_problem("", case_folder) == "Choose the folder to add."
    assert folder_problem("   ", case_folder) == "Choose the folder to add."
    assert folder_problem("relative/folder", case_folder) == "Give the full path of the folder."
    assert "not a folder" in folder_problem(str(a_file), case_folder)
    assert "not a folder" in folder_problem(str(tmp_path / "missing"), case_folder)
    assert "case folder" in folder_problem(str(case_folder), case_folder)
    assert "holds the case folder" in folder_problem(str(case_folder.parent), case_folder)
    assert "holds the case folder" in folder_problem(str(tmp_path), case_folder)
    assert "evidences folder" in folder_problem(str(case_folder / "evidences"), case_folder)
    assert "evidences folder" in folder_problem(str(case_folder / "evidences" / "disk"), case_folder)
    assert "logs folder" in folder_problem(str(case_folder / "logs"), case_folder)


@posix_only
def test_folder_problem_sees_through_a_link_to_the_case_folder(case_folder, tmp_path):
    link = tmp_path / "link_to_case"
    link.symlink_to(case_folder, target_is_directory=True)

    assert "case folder" in folder_problem(str(link), case_folder)


@posix_only
def test_folders_are_compared_by_identity_not_by_the_text_of_the_path(case_folder, tmp_path, monkeypatch):
    """A second path to the same folder (another mount, letters in another case) that resolve() keeps."""
    second = tmp_path / "second_path"
    second.symlink_to(case_folder.parent, target_is_directory=True)
    # As for a second mount: the path is not resolved to the first one
    monkeypatch.setattr(dialog_module, "_resolved", lambda path: Path(os.path.abspath(path)))

    assert "case folder" in folder_problem(str(second / "CASE-1"), case_folder)
    assert "holds the case folder" in folder_problem(str(second), case_folder)
    assert "evidences folder" in folder_problem(str(second / "CASE-1" / "evidences" / "disk"), case_folder)
    assert "logs folder" in folder_problem(str(second / "CASE-1" / "logs"), case_folder)
    assert folder_problem(str(second / "CASE-1" / "mounted"), case_folder) is None


@posix_only
@not_root
def test_a_folder_that_cannot_be_read_is_refused(case_folder, tmp_path):
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0)
    try:
        problem = folder_problem(str(locked), case_folder)
    finally:
        locked.chmod(0o755)

    assert problem == "This folder cannot be read (PermissionError)."


def test_label_problem():
    existing = ["Disk Image", "4Dell Latitude CPi", ""]

    assert label_problem("Mounted Image", existing) is None
    assert label_problem("  Mounted Image  ", existing) is None
    assert label_problem("", existing) == "Give the evidence a name."
    assert label_problem("   ", existing) == "Give the evidence a name."
    assert "at least one letter or digit" in label_problem("---", existing)
    assert "at least one letter or digit" in label_problem("äöü", existing)
    assert "longer than" in label_problem("a" * (MAX_LABEL_LENGTH + 1), existing)
    assert label_problem("a" * MAX_LABEL_LENGTH, existing) is None
    assert "cannot be shown" in label_problem("Disk\nImage 2", existing)
    assert "cannot be shown" in label_problem("Disk\x1b[0m", existing)
    for name in ("AUX", "con", "Nul", "PRN", "COM1", "lpt9"):
        assert "Windows reserves this name" in label_problem(name, existing), name
    assert label_problem("COM10", existing) is None
    assert label_problem("console", existing) is None
    # The same folder name in the case, however the name is written
    for name in ("Disk Image", "disk image", "DISK_IMAGE", "disk-image", " Disk  Image "):
        assert "already has an evidence with this name" in label_problem(name, existing), name
    assert slugify_label("4dell latitude cpi", 0) == slugify_label("4Dell Latitude CPi", 0)
    assert "already has an evidence" in label_problem("4dell latitude cpi", existing)
    # The comparison of adding an image (issue #157): two names, one folder
    assert "already has an evidence" in label_problem("pc-a", ["PC_A"])


@posix_only
@not_root
def test_is_writable_asks_without_writing(tmp_path, monkeypatch):
    folder = make_folder(tmp_path / "folder")
    before = sorted(path.name for path in folder.iterdir())

    assert is_writable(folder) is True
    folder.chmod(0o555)
    try:
        # Not on a read-only file system: another user or program can still write
        assert is_writable(folder) is None
    finally:
        folder.chmod(0o755)
    assert sorted(path.name for path in folder.iterdir()) == before

    # A read-only file system is the only "no"
    monkeypatch.setattr(dialog_module, "_on_read_only_file_system", lambda path: True)
    assert is_writable(folder) is False
    monkeypatch.setattr(dialog_module, "_on_read_only_file_system", lambda path: None)
    assert is_writable(folder) is True


def test_read_only_file_system_is_asked_of_the_operating_system(tmp_path):
    folder = make_folder(tmp_path / "folder")

    assert dialog_module._on_read_only_file_system(folder) is False
    assert dialog_module._on_read_only_file_system(tmp_path / "missing") is None


def test_is_writable_on_windows_never_says_yes(tmp_path, monkeypatch):
    """There, the permission question says nothing about a folder."""
    folder = make_folder(tmp_path / "folder")
    monkeypatch.setattr(dialog_module.sys, "platform", "win32")

    monkeypatch.setattr(dialog_module, "_on_read_only_file_system", lambda path: False)
    assert is_writable(folder) is None
    monkeypatch.setattr(dialog_module, "_on_read_only_file_system", lambda path: None)
    assert is_writable(folder) is None
    monkeypatch.setattr(dialog_module, "_on_read_only_file_system", lambda path: True)
    assert is_writable(folder) is False


# ---------------------------------------------------------------------------
# The form
# ---------------------------------------------------------------------------

@pytest.fixture
def no_boxes(monkeypatch):
    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))


@pytest.fixture
def form(qtbot, case_folder, no_boxes):
    dialog = AddFolderEvidenceDialog(case_folder, ["Disk Image"])
    qtbot.addWidget(dialog)
    dialog.show()
    _settle()
    return dialog


def test_form_says_when_the_accessed_time_is_stored(form):
    hints = [label.text() for label in form.findChildren(QLabel)]

    assert any("the accessed time only for a folder on a read-only file system" in text for text in hints)


def test_form_starts_empty_and_cannot_be_accepted(form):
    assert form.windowTitle() == "Add Folder"
    assert form.folder_edit.text() == "" and form.label_edit.text() == ""
    assert form.file_times_check.isChecked() is False
    assert form.add_button.isEnabled() is False
    assert form.problem_label.text() == ""
    assert form.writable_label.isVisible() is False


def test_name_follows_the_folder_until_it_is_edited(form, tmp_path, qtbot):
    first = make_folder(tmp_path / "Mounted Image")
    second = make_folder(tmp_path / "Other Copy")

    form.folder_edit.setText(str(first))
    assert form.label_edit.text() == "Mounted Image"
    assert form.add_button.isEnabled() is True

    form.folder_edit.setText(str(second) + os.sep)
    assert form.label_edit.text() == "Other Copy"

    form.label_edit.clear()
    qtbot.keyClicks(form.label_edit, "Laptop of A")
    form.folder_edit.setText(str(first))
    assert form.label_edit.text() == "Laptop of A"
    assert form.evidence_label() == "Laptop of A"
    assert form.folder_path() == first


def test_a_name_the_case_has_is_refused(form, tmp_path, qtbot):
    form.folder_edit.setText(str(make_folder(tmp_path / "disk_image")))

    assert form.add_button.isEnabled() is False
    assert "already has an evidence with this name" in form.problem_label.text()

    form.label_edit.clear()
    qtbot.keyClicks(form.label_edit, "Disk Image 2")
    assert form.add_button.isEnabled() is True
    assert form.problem_label.text() == ""


def test_refused_folder_is_named_and_cannot_be_accepted(form, case_folder):
    form.folder_edit.setText(str(case_folder))

    assert form.add_button.isEnabled() is False
    assert "case folder" in form.problem_label.text()
    form._accept_if_valid()
    assert form.result() != QDialog.Accepted


@posix_only
@not_root
def test_writable_folder_shows_a_warning_and_can_be_added(form, tmp_path, monkeypatch):
    folder = make_folder(tmp_path / "Mounted Image")

    form.folder_edit.setText(str(folder))
    assert form.writable_label.isVisible() is True
    assert form.writable_label.text().startswith("This folder can be written to.")
    assert "access times" in form.writable_label.text()
    assert form.add_button.isEnabled() is True
    assert form.writable() is True

    # Not known: the warning says so
    monkeypatch.setattr(dialog_module, "is_writable", lambda path: None)
    form.folder_edit.setText(str(folder) + os.sep)
    assert form.writable_label.isVisible() is True
    assert form.writable_label.text().startswith("It is not known whether this folder can be written to")
    assert form.writable() is None
    assert form.add_button.isEnabled() is True

    # A read-only file system: no warning
    monkeypatch.setattr(dialog_module, "is_writable", lambda path: False)
    form.folder_edit.setText(str(folder))
    assert form.writable_label.isVisible() is False
    assert form.writable() is False
    assert form.add_button.isEnabled() is True


def test_no_writable_warning_for_a_folder_that_is_refused(form, case_folder):
    form.folder_edit.setText(str(case_folder))

    assert form.writable_label.isVisible() is False
    assert form.writable() is None


@posix_only
def test_resolved_folder_follows_a_link_and_the_folder_is_kept_as_given(form, tmp_path):
    folder = make_folder(tmp_path / "Mounted Image")
    link = tmp_path / "link"
    link.symlink_to(folder, target_is_directory=True)

    form.folder_edit.setText(str(link))

    assert form.folder_path() == link
    assert form.resolved_folder() == folder.resolve()
    assert form.evidence_label() == "link"


def test_accept_checks_the_folder_again(form, tmp_path):
    folder = tmp_path / "Mounted Image"
    folder.mkdir()
    form.folder_edit.setText(str(folder))
    assert form.add_button.isEnabled() is True
    folder.rmdir()

    form.add_button.click()

    assert form.result() != QDialog.Accepted
    assert form.isVisible() is True
    assert "not a folder" in form.problem_label.text()


def test_choices_are_returned(form, tmp_path):
    folder = make_folder(tmp_path / "Mounted Image")
    form.folder_edit.setText(str(folder))
    form.file_times_check.setChecked(True)

    form.add_button.click()

    assert form.result() == QDialog.Accepted
    assert form.folder_path() == folder
    assert form.evidence_label() == "Mounted Image"
    assert form.store_file_times() is True


def test_browse_fills_the_folder_and_starts_in_the_case_folder(form, case_folder, tmp_path, monkeypatch):
    folder = make_folder(tmp_path / "Mounted Image")
    calls: List[tuple] = []

    def chosen(parent, title, start, options):
        calls.append((title, start, options))
        return str(folder)

    monkeypatch.setattr(QFileDialog, "getExistingDirectory", staticmethod(chosen))

    form.browse_button.click()

    assert form.folder_edit.text() == str(folder)
    assert calls[0][1] == str(case_folder)
    # A link to a folder is kept as chosen, not replaced by its target
    assert calls[0][2] & QFileDialog.DontResolveSymlinks

    monkeypatch.setattr(QFileDialog, "getExistingDirectory", staticmethod(lambda *args: ""))
    form.browse_button.click()
    assert form.folder_edit.text() == str(folder)


def test_texts_from_the_form_are_plain_text(form, tmp_path):
    folder = tmp_path / "<b>bold<i>"
    folder.mkdir()
    form.folder_edit.setText(str(folder))

    assert form.problem_label.textFormat() == Qt.PlainText
    assert form.writable_label.textFormat() == Qt.PlainText
    for label in form.findChildren(QLabel):
        assert str(folder) not in label.text()


# ---------------------------------------------------------------------------
# The main window
# ---------------------------------------------------------------------------

@pytest.fixture
def env(qtbot, tmp_path, monkeypatch):
    """A shown MainWindow with a case of one evidence, and a folder to add."""
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)
    # SleuthKit is not installed: a folder does not need it
    for module in (extractor_module, sleuthkit_utils):
        monkeypatch.setattr(module, "get_sleuthkit_bin", lambda name: None)

    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))

    warnings: List[tuple] = []
    monkeypatch.setattr(
        main_module, "_show_plain_warning", lambda parent, title, text: warnings.append((title, text))
    )

    folder = make_folder(tmp_path / "mounted" / "Mounted Image")
    choice = {"folder": folder, "label": None, "times": False, "accept": True}
    forms: List[AddFolderEvidenceDialog] = []

    def fake_exec(dialog):
        forms.append(dialog)
        dialog.folder_edit.setText(str(choice["folder"]))
        if choice["label"] is not None:
            dialog.label_edit.setText(choice["label"])
        dialog.file_times_check.setChecked(choice["times"])
        if not choice["accept"] or not dialog._validate():
            return QDialog.Rejected
        return QDialog.Accepted

    monkeypatch.setattr(AddFolderEvidenceDialog, "exec", fake_exec)

    base_dir = tmp_path / "base_dir"
    (base_dir / "config").mkdir(parents=True)
    for name in ("config.yml", "settings.defaults.json"):
        source = CODE_ROOT / "config" / name
        if source.exists():
            shutil.copy2(source, base_dir / "config" / name)

    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=20, evidence_count=1, domain_count=3)
    window = main_module.MainWindow(base_dir)
    window.show()
    enabled_without_case = window.add_folder_button.isEnabled()
    window._open_case(case.case_folder, case.case_db_path)
    qtbot.waitUntil(lambda: window.main_tabs.count() == 2, timeout=TIMEOUT_MS)
    _settle()

    class Env:
        pass

    e = Env()
    e.window = window
    e.case = case
    e.folder = folder
    e.choice = choice
    e.forms = forms
    e.warnings = warnings
    e.enabled_without_case = enabled_without_case
    e.qtbot = qtbot
    e.monkeypatch = monkeypatch
    yield e

    window.close()
    QThreadPool.globalInstance().waitForDone(10000)
    QCoreApplication.processEvents()
    window.deleteLater()
    QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


def case_rows(env, sql: str, parameters: tuple = ()) -> list:
    conn = sqlite3.connect(env.case.case_db_path)
    try:
        return [tuple(row) for row in conn.execute(sql, parameters)]
    finally:
        conn.close()


def new_evidences(env) -> list:
    """Evidence rows added by the test."""
    rows = case_rows(
        env, "SELECT id, label, source_path, size, partition_info, read_only FROM evidences ORDER BY id"
    )
    return [row for row in rows if row[0] not in env.case.evidence_ids]


def evidence_db(env, label: str) -> Path:
    slug = slugify_label(label, 0)
    return Path(env.case.case_folder) / "evidences" / slug / f"evidence_{slug}.sqlite"


def evidence_rows(env, label: str, sql: str) -> list:
    conn = sqlite3.connect(evidence_db(env, label))
    try:
        return [tuple(row) for row in conn.execute(sql)]
    finally:
        conn.close()


def folder_options(env, label: str, evidence_id: int):
    conn = sqlite3.connect(evidence_db(env, label))
    try:
        return get_folder_evidence_options(conn, evidence_id)
    finally:
        conn.close()


def audit_entries(env, evidence_id: int) -> list:
    return [
        (level, action, json.loads(details))
        for level, action, details in case_rows(
            env,
            "SELECT level, action, details_json FROM case_audit_log "
            "WHERE category = 'evidence' AND target_id = ? ORDER BY id",
            (evidence_id,),
        )
    ]


def test_button_is_beside_add_evidence_and_needs_a_case(env):
    window = env.window
    add_evidence, add_folder, remove = (
        window.add_evidence_button, window.add_folder_button, window.remove_evidence_button
    )

    assert add_folder.text() == "Add Folder"
    assert env.enabled_without_case is False
    assert add_folder.isEnabled() is True
    assert add_folder.isVisible() is True
    assert add_folder.parentWidget() is add_evidence.parentWidget()
    assert add_evidence.y() == add_folder.y() == remove.y()
    assert add_evidence.x() < add_folder.x() < remove.x()


def test_form_gets_the_case_folder_and_the_names_of_the_case(env):
    env.choice["accept"] = False

    env.window._add_folder_evidence_dialog()

    [form] = env.forms
    assert form._case_folder == Path(env.case.case_folder)
    existing = [row[0] for row in case_rows(env, "SELECT label FROM evidences")]
    assert form._existing_labels == existing


def test_cancel_records_nothing(env):
    env.choice["accept"] = False

    env.window._add_folder_evidence_dialog()

    assert new_evidences(env) == []
    assert env.window.main_tabs.count() == 2
    assert env.warnings == []


def test_adding_a_folder_records_it_and_makes_its_file_list(env):
    window = env.window

    window._add_folder_evidence_dialog()

    [(evidence_id, label, source_path, size, partition_info, read_only)] = new_evidences(env)
    assert label == "Mounted Image"
    assert source_path == str(env.folder)
    assert size is None and partition_info is None
    assert read_only == 1
    assert env.warnings == []

    # The tab, named like the evidence, is shown
    assert window.main_tabs.count() == 3
    assert window.main_tabs.tabText(2) == "Mounted Image"
    assert window.main_tabs.currentIndex() == 2
    assert evidence_id in window._evidence_tabs

    # The choices are kept with the evidence
    options = folder_options(env, label, evidence_id)
    assert options["store_file_times"] is False
    assert options["writable_when_added"] == is_writable(env.folder)
    assert options["resolved_folder"] == str(env.folder.resolve())
    assert options["recorded_at_utc"].endswith("Z")

    # The file list, made without SleuthKit
    assert evidence_rows(
        env, label,
        "SELECT file_path, partition_index, import_source, modified_ts, deleted, inode "
        "FROM file_list ORDER BY file_path",
    ) == [
        ("/Users/alice/AppData/Local/Google/Chrome/User Data/Default/History", -1, "folder", None, 0, None),
        ("/Users/alice/NTUSER.DAT", -1, "folder", None, 0, None),
        ("/notes.txt", -1, "folder", None, 0, None),
    ]
    manifest = json.loads(
        (evidence_db(env, label).parent / "file_list" / "manifest.json").read_text()
    )
    assert (manifest["source"], manifest["status"], manifest["file_times"]) == ("folder_walk", "ok", "not_stored")
    assert manifest["folder"] == str(env.folder)
    assert manifest["folder_resolved"] == manifest["folder_resolved_when_added"] == str(env.folder.resolve())
    assert manifest["folder_differs_from_added"] is False

    # The case audit log has the evidence and the choices
    added, chosen = audit_entries(env, evidence_id)
    assert added[1] == "added"
    assert added[2] == {"label": label, "source_path": str(env.folder), "size_bytes": None}
    assert chosen[1] == "folder_options"
    assert chosen[2] == {
        "label": label,
        "folder": str(env.folder),
        "resolved_folder": str(env.folder.resolve()),
        "store_file_times": False,
        "writable_when_added": is_writable(env.folder),
        "options_stored": True,
    }
    assert chosen[0] == ("WARNING" if is_writable(env.folder) else "INFO")

    # The Case Info tab lists it
    labels = [evidence["label"] for evidence in window.case_data.list_evidences()]
    assert "Mounted Image" in labels


def test_file_times_are_stored_when_the_box_is_checked(env):
    env.choice.update(times=True, label="Laptop of A")

    env.window._add_folder_evidence_dialog()

    [(evidence_id, label, *_rest)] = new_evidences(env)
    assert label == "Laptop of A"
    assert env.window.main_tabs.tabText(2) == "Laptop of A"
    assert folder_options(env, label, evidence_id)["store_file_times"] is True
    # The test folder is not on a read-only file system: no accessed time
    assert set(evidence_rows(env, label, "SELECT modified_ts, accessed_ts FROM file_list")) == {
        ("2017-07-14T02:40:00Z", None),
    }
    assert audit_entries(env, evidence_id)[1][2]["store_file_times"] is True
    assert env.warnings == []


def test_accessed_time_is_stored_for_a_folder_on_a_read_only_file_system(env):
    from core.evidence_fs import MountedFS

    env.choice["times"] = True
    env.monkeypatch.setattr(dialog_module, "is_writable", lambda path: False)
    env.monkeypatch.setattr(MountedFS, "on_read_only_file_system", lambda self: True)

    env.window._add_folder_evidence_dialog()

    [(evidence_id, label, *_rest)] = new_evidences(env)
    assert folder_options(env, label, evidence_id)["writable_when_added"] is False
    assert set(evidence_rows(env, label, "SELECT modified_ts, accessed_ts FROM file_list")) == {
        ("2017-07-14T02:40:00Z", "2017-07-14T02:40:00Z"),
    }
    assert audit_entries(env, evidence_id)[1][0] == "INFO"
    assert env.warnings == []


def test_the_folder_is_not_changed(env):
    def snapshot():
        return {
            path.relative_to(env.folder).as_posix(): (path.is_dir(), path.stat().st_size, path.stat().st_mtime_ns)
            for path in env.folder.rglob("*")
        }

    before = snapshot()
    env.window._add_folder_evidence_dialog()

    assert snapshot() == before


def test_the_same_folder_can_be_added_only_under_another_name(env):
    env.window._add_folder_evidence_dialog()
    assert len(new_evidences(env)) == 1

    env.window._add_folder_evidence_dialog()  # the name is taken: the form refuses

    assert len(new_evidences(env)) == 1
    assert "already has an evidence with this name" in env.forms[-1].problem_label.text()

    env.choice["label"] = "Mounted Image second"
    env.window._add_folder_evidence_dialog()
    assert [row[1] for row in new_evidences(env)] == ["Mounted Image", "Mounted Image second"]


def test_the_write_refuses_a_taken_name_that_passed_the_form(env):
    """The check where the row is written (issue #157), for a way that skips the form's check."""
    env.monkeypatch.setattr(dialog_module, "label_problem", lambda label, existing: None)
    env.choice["label"] = "bench_evidence_1"  # the folder of the evidence of the fixture case

    env.window._add_folder_evidence_dialog()

    assert new_evidences(env) == []
    [(title, text)] = env.warnings
    assert title == "Adding Evidence Failed"
    assert "already has an evidence named 'Bench Evidence 1'" in text
    assert env.window.main_tabs.count() == 2


def test_without_the_automatic_file_list_nothing_is_listed(env):
    env.window.app_config.extraction.auto_generate_file_list = False

    env.window._add_folder_evidence_dialog()

    [(evidence_id, label, *_rest)] = new_evidences(env)
    assert folder_options(env, label, evidence_id) is not None
    assert evidence_rows(env, label, "SELECT COUNT(*) FROM file_list") == [(0,)]
    assert env.warnings == []
    assert env.window.main_tabs.count() == 3


@posix_only
@not_root
def test_an_unreadable_folder_is_reported_as_an_incomplete_list(env):
    locked = env.folder / "locked"
    locked.mkdir()
    locked.chmod(0)
    try:
        env.window._add_folder_evidence_dialog()
    finally:
        locked.chmod(0o755)

    [(title, text)] = env.warnings
    assert title == main_module.FILE_LIST_INCOMPLETE_TITLE
    assert "is incomplete: 1 folder or entry could not be read (locked: PermissionError" in text
    assert "Files of the folder can be missing from the file list" in text
    assert "fls" not in text and "partition" not in text
    [(evidence_id, label, *_rest)] = new_evidences(env)
    assert evidence_rows(env, label, "SELECT COUNT(*) FROM file_list") == [(3,)]


def test_a_failed_walk_is_reported_without_naming_partitions(env):
    from core.evidence_fs import MountedFS

    def broken(self, on_left_out=None, on_folder=None):
        yield from ()
        raise RuntimeError("the folder went away")

    env.monkeypatch.setattr(MountedFS, "walk_files", broken)

    env.window._add_folder_evidence_dialog()

    [(title, text)] = env.warnings
    assert title == main_module.FILE_LIST_GENERATION_FAILED_TITLE
    assert "the folder went away" in text
    assert "extractors find nothing in the folder" in text
    assert "partition" not in text
    assert len(new_evidences(env)) == 1


def test_options_that_cannot_be_stored_are_reported_and_no_times_are_listed(env):
    import core.database as database

    def failing(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    env.monkeypatch.setattr(database, "set_folder_evidence_options", failing)
    env.choice["times"] = True

    env.window._add_folder_evidence_dialog()

    [(title, text)] = env.warnings
    assert title == "Folder Options Not Stored"
    assert "The file list is made without file times" in text
    [(evidence_id, label, *_rest)] = new_evidences(env)
    assert set(evidence_rows(env, label, "SELECT modified_ts FROM file_list")) == {(None,)}
    chosen = audit_entries(env, evidence_id)[1]
    assert chosen[0] == "WARNING"
    assert chosen[2]["store_file_times"] is False and chosen[2]["options_stored"] is False


def test_options_that_cannot_be_stored_are_reported_also_when_the_tab_fails(env):
    import core.database as database

    def failing(*args, **kwargs):
        raise sqlite3.OperationalError("database is locked")

    original = main_module.MainWindow._build_evidence_tab

    def build(self, evidence_id, *args, **kwargs):
        if int(evidence_id) not in env.case.evidence_ids:
            raise RuntimeError("simulated failure")
        return original(self, evidence_id, *args, **kwargs)

    env.monkeypatch.setattr(database, "set_folder_evidence_options", failing)
    env.monkeypatch.setattr(main_module.MainWindow, "_build_evidence_tab", build)

    env.window._add_folder_evidence_dialog()

    assert [title for title, _text in env.warnings] == ["Folder Options Not Stored", "Evidence Tab Failed"]


@posix_only
def test_a_folder_added_through_a_link_records_what_it_resolves_to(env, tmp_path):
    link = tmp_path / "link to image"
    link.symlink_to(env.folder, target_is_directory=True)
    env.choice["folder"] = link

    env.window._add_folder_evidence_dialog()

    [(evidence_id, label, source_path, *_rest)] = new_evidences(env)
    assert label == "link to image"
    assert source_path == str(link)
    assert folder_options(env, label, evidence_id)["resolved_folder"] == str(env.folder.resolve())
    details = audit_entries(env, evidence_id)[1][2]
    assert (details["folder"], details["resolved_folder"]) == (str(link), str(env.folder.resolve()))
    assert evidence_rows(env, label, "SELECT COUNT(*) FROM file_list") == [(3,)]
    assert env.warnings == []


def test_failure_to_build_the_tab_keeps_the_evidence_and_names_the_folder(env):
    original = main_module.MainWindow._build_evidence_tab

    def build(self, evidence_id, *args, **kwargs):
        if int(evidence_id) not in env.case.evidence_ids:
            raise RuntimeError("simulated failure")
        return original(self, evidence_id, *args, **kwargs)

    env.monkeypatch.setattr(main_module.MainWindow, "_build_evidence_tab", build)

    env.window._add_folder_evidence_dialog()

    assert len(new_evidences(env)) == 1
    [(title, text)] = env.warnings
    assert title == "Evidence Tab Failed"
    assert text.startswith("Mounted Image was added to the case, but building the evidence tab failed")
    assert "do not add the folder a second time" in text
    assert "Its file list was not generated" in text
    assert env.window.main_tabs.count() == 2


def test_folder_evidence_is_opened_again_with_the_case(env):
    window = env.window
    window._add_folder_evidence_dialog()
    [(evidence_id, label, *_rest)] = new_evidences(env)

    window._open_case(env.case.case_folder, env.case.case_db_path)
    env.qtbot.waitUntil(lambda: window.main_tabs.count() == 3, timeout=TIMEOUT_MS)
    _settle()

    assert [window.main_tabs.tabText(index) for index in range(1, 3)][-1] == "Mounted Image"
    assert folder_options(env, label, evidence_id)["store_file_times"] is False
    assert evidence_rows(env, label, "SELECT COUNT(*) FROM file_list") == [(3,)]
