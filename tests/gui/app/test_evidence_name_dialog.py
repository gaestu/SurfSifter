"""The name of an image that cannot keep its own (issue #157).

An image is named after its file. When the case has an evidence whose name
gives the same folder (``evidences/<slug>/``), or the image is already an
evidence of the case, **Add Evidence** asks for the name in the Evidence
Name dialog:

- it proposes a free name (``suspect_2``), which the investigator can change;
- a name whose folder the case has is refused with the reason;
- Cancel skips the image; nothing is named without asking;
- the same image added again is named as such;
- a file name without a letter or digit (``___.E01``, ``диск.E01``) names no
  folder: the dialog shows it as it is, with the reason, until a usable
  name is typed.

Below the dialog, the write of the row refuses a taken name whoever calls
it (``core.database.insert_evidence``); a case from an earlier version with
two rows of one name still opens.
"""
from __future__ import annotations

import shutil
import sqlite3
import sys
from pathlib import Path
from typing import List

import pytest
from PySide6.QtCore import QCoreApplication, QEvent, Qt, QThreadPool
from PySide6.QtWidgets import QDialog, QFileDialog, QMessageBox

import app.main as main_module
from app.common.dialogs import EvidenceNameDialog
from app.common.dialogs.evidence_name import is_same_image
from app.features.urls import UrlsTab
from core.database import slugify_label
from tests.fixtures.url_fixtures import build_url_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 15000
CODE_ROOT = Path(__file__).resolve().parents[3]
EWF_BYTES = b"EVF\x09\x0d\x0a\xff\x00"


def _settle() -> None:
    for _ in range(5):
        QCoreApplication.processEvents()


@pytest.fixture
def no_boxes(monkeypatch):
    def unexpected_box(*args, **kwargs):
        raise AssertionError(f"unexpected QMessageBox: {args[1:3]}")

    for name in ("critical", "warning", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, staticmethod(unexpected_box))


# ---------------------------------------------------------------------------
# The dialog
# ---------------------------------------------------------------------------

def _dialog(qtbot, **kwargs) -> EvidenceNameDialog:
    arguments = dict(
        image_path=Path("/mnt/disk_B/suspect.E01"),
        proposed_label="suspect_2",
        existing_labels=["suspect"],
        taken_by="suspect",
    )
    arguments.update(kwargs)
    dialog = EvidenceNameDialog(**arguments)
    qtbot.addWidget(dialog)
    dialog.show()
    _settle()
    return dialog


def test_dialog_proposes_the_free_name(qtbot, no_boxes):
    dialog = _dialog(qtbot)

    assert dialog.windowTitle() == "Evidence Name"
    assert dialog.label_edit.text() == "suspect_2"
    assert dialog.label_edit.selectedText() == "suspect_2"
    assert dialog.add_button.text() == "Add Image"
    assert dialog.add_button.isEnabled() is True
    assert dialog.problem_label.text() == ""
    assert dialog.image_edit.text() == str(Path("/mnt/disk_B/suspect.E01"))
    assert dialog.image_edit.isReadOnly() is True
    assert dialog.message_label.text() == (
        'The case already has an evidence named "suspect", which uses the same evidence folder '
        "(evidences/suspect). Each evidence needs a folder of its own for its database and the "
        "output of the extractors. Give this image another name."
    )
    assert dialog.evidence_label() == "suspect_2"


def test_dialog_refuses_a_taken_name_with_the_reason(qtbot, no_boxes):
    dialog = _dialog(qtbot, existing_labels=["suspect", "PC_A"])

    for taken in ("suspect", "SUSPECT", " Suspect ", "pc-a"):
        dialog.label_edit.setText(taken)
        assert dialog.add_button.isEnabled() is False, taken
        assert dialog.problem_label.text() == (
            "The case already has an evidence with this name. Give this one another name."
        )
        dialog._accept_if_valid()
        assert dialog.result() != QDialog.Accepted

    dialog.label_edit.setText("")
    assert dialog.problem_label.text() == "Give the evidence a name."
    assert dialog.add_button.isEnabled() is False

    dialog.label_edit.clear()
    qtbot.keyClicks(dialog.label_edit, "  Laptop B  ")
    assert dialog.add_button.isEnabled() is True
    assert dialog.problem_label.text() == ""
    dialog._accept_if_valid()
    assert dialog.result() == QDialog.Accepted
    assert dialog.evidence_label() == "Laptop B"


def test_dialog_names_the_same_image(qtbot, no_boxes):
    dialog = _dialog(qtbot, taken_by="suspect", same_image_as="suspect")

    assert dialog.message_label.text() == (
        'This image is already an evidence of the case, named "suspect". '
        "Add it again as another evidence, under another name?"
    )


NO_SLUG_TEXT = (
    "The file name of this image has no letter or digit (a-z, 0-9), so it cannot "
    "name the folder of the evidence. Give the evidence a name."
)


def test_dialog_for_a_file_name_without_a_letter_or_digit(qtbot, no_boxes):
    dialog = _dialog(
        qtbot, image_path=Path("/mnt/disk_B/___.E01"), proposed_label="___", taken_by=None, no_slug=True
    )

    assert dialog.message_label.text() == NO_SLUG_TEXT
    # The file name as it is, no proposal; the reason below it
    assert dialog.label_edit.text() == "___"
    assert dialog.problem_label.text() == "The evidence name needs at least one letter or digit (a-z, 0-9)."
    assert dialog.add_button.isEnabled() is False

    dialog.label_edit.setText("Disk B")
    assert dialog.add_button.isEnabled() is True
    assert dialog.problem_label.text() == ""


def test_dialog_names_the_same_image_first(qtbot, no_boxes):
    """Same image, then a file name without a letter or digit, then a taken name."""
    same = _dialog(qtbot, proposed_label="___", taken_by=None, same_image_as="Disk B", no_slug=True)
    assert same.message_label.text().startswith("This image is already an evidence of the case")

    no_slug = _dialog(qtbot, proposed_label="___", taken_by="suspect", no_slug=True)
    assert no_slug.message_label.text() == NO_SLUG_TEXT


def test_dialog_texts_are_plain_text(qtbot, no_boxes):
    dialog = _dialog(
        qtbot,
        image_path=Path("/mnt/<b>disk</b>/suspect.E01"),
        existing_labels=["<i>suspect</i>"],
        taken_by="<i>suspect</i>",
    )

    dialog.label_edit.setText("<i>Suspect</i>")  # the reason is shown
    for label in (dialog.message_label, dialog.problem_label):
        assert label.textFormat() == Qt.PlainText, label.text()
    assert dialog.problem_label.text()
    assert "<b>disk</b>" in dialog.image_edit.text()  # a line edit shows text as it is
    assert '"<i>suspect</i>"' in dialog.message_label.text()


@pytest.mark.skipif(sys.platform == "win32", reason="symbolic link")
def test_same_image_is_compared_by_the_file(tmp_path):
    image = tmp_path / "disk_A" / "suspect.E01"
    image.parent.mkdir()
    image.write_bytes(EWF_BYTES)
    other = tmp_path / "disk_B" / "suspect.E01"
    other.parent.mkdir()
    other.write_bytes(EWF_BYTES)
    link = tmp_path / "link"
    link.symlink_to(image.parent, target_is_directory=True)

    assert is_same_image(image, Path(str(image)))
    assert is_same_image(image, link / "suspect.E01")
    assert is_same_image(image, tmp_path / "disk_A" / ".." / "disk_A" / "suspect.E01")
    assert not is_same_image(image, other)
    # An image that is gone is compared by its path
    assert is_same_image(Path("/gone/suspect.E01"), Path("/gone/suspect.E01"))
    assert not is_same_image(Path("/gone/suspect.E01"), Path("/gone/other.E01"))


# ---------------------------------------------------------------------------
# Add Evidence in the main window
# ---------------------------------------------------------------------------

@pytest.fixture
def env(qtbot, tmp_path, monkeypatch, no_boxes):
    """A shown MainWindow with a case of one evidence, and images to add."""
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(UrlsTab, "_start_search_index_build", lambda self: None)
    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)

    warnings: List[tuple] = []
    monkeypatch.setattr(
        main_module, "_show_plain_warning", lambda parent, title, text: warnings.append((title, text))
    )
    monkeypatch.setattr(main_module.MainWindow, "_auto_generate_file_list", lambda self, tab, **kw: True)
    monkeypatch.setattr(main_module, "find_ewf_segments", lambda path: [path])
    monkeypatch.setattr(main_module, "list_ewf_partitions", lambda segments: [])

    images = {}
    for disk in ("disk_A", "disk_B", "disk_C"):
        image = tmp_path / "images" / disk / "suspect.E01"
        image.parent.mkdir(parents=True)
        image.write_bytes(EWF_BYTES)
        images[disk] = image
    selected: List[Path] = []
    monkeypatch.setattr(
        QFileDialog, "getOpenFileNames", staticmethod(lambda *a, **k: ([str(p) for p in selected], ""))
    )

    # The Evidence Name dialog: what the investigator does in it
    choice = {"label": None, "accept": True}
    dialogs: List[EvidenceNameDialog] = []

    def fake_exec(dialog):
        dialogs.append(dialog)
        if choice["label"] is not None:
            dialog.label_edit.setText(choice["label"])
        if not choice["accept"] or not dialog._validate():
            return QDialog.Rejected
        return QDialog.Accepted

    monkeypatch.setattr(EvidenceNameDialog, "exec", fake_exec)

    base_dir = tmp_path / "base_dir"
    (base_dir / "config").mkdir(parents=True)
    for name in ("config.yml", "settings.defaults.json"):
        source = CODE_ROOT / "config" / name
        if source.exists():
            shutil.copy2(source, base_dir / "config" / name)

    case = build_url_fixture_case(tmp_path / "case", rows_per_evidence=5, evidence_count=1, domain_count=2)

    class Env:
        pass

    e = Env()
    e.case = case
    e.images = images
    e.selected = selected
    e.choice = choice
    e.dialogs = dialogs
    e.warnings = warnings
    e.monkeypatch = monkeypatch
    e.window = None

    def open_case():
        window = main_module.MainWindow(base_dir)
        window.show()
        expected = 1 + len(case_rows(e, "SELECT id FROM evidences"))
        window._open_case(case.case_folder, case.case_db_path)
        qtbot.waitUntil(lambda: window.main_tabs.count() == expected, timeout=TIMEOUT_MS)
        _settle()
        e.window = window
        return window

    e.open_case = open_case
    yield e

    if e.window is not None:
        e.window.close()
        QThreadPool.globalInstance().waitForDone(10000)
        QCoreApplication.processEvents()
        e.window.deleteLater()
        QCoreApplication.sendPostedEvents(None, QEvent.DeferredDelete)


def case_rows(env, sql: str, parameters: tuple = ()) -> list:
    conn = sqlite3.connect(env.case.case_db_path)
    try:
        return [tuple(row) for row in conn.execute(sql, parameters)]
    finally:
        conn.close()


def new_evidences(env) -> list:
    """(label, source_path) of the evidences added by the test."""
    rows = case_rows(env, "SELECT id, label, source_path FROM evidences ORDER BY id")
    return [(label, source) for evidence_id, label, source in rows if evidence_id not in env.case.evidence_ids]


def insert_rows(env, rows) -> None:
    """Evidence rows written as an earlier version wrote them, before the case is opened."""
    conn = sqlite3.connect(env.case.case_db_path)
    try:
        with conn:
            case_id = conn.execute("SELECT id FROM cases").fetchone()[0]
            for label, source in rows:
                conn.execute(
                    "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (?, ?, ?, ?)",
                    (case_id, label, str(source), "2026-01-01T00:00:00Z"),
                )
    finally:
        conn.close()


def evidence_folder(env, label: str) -> Path:
    return Path(env.case.case_folder) / "evidences" / slugify_label(label, 0)


def add(env, *disks: str) -> None:
    env.selected[:] = [env.images[disk] for disk in disks]
    env.window._add_evidence_dialog()


def test_a_free_file_name_is_used_without_asking(env):
    env.open_case()

    add(env, "disk_A")

    assert env.dialogs == []
    assert new_evidences(env) == [("suspect", str(env.images["disk_A"]))]
    assert env.window.main_tabs.tabText(2) == "suspect.E01"
    assert env.warnings == []


def test_two_images_with_one_file_name_get_two_folders_and_two_databases(env):
    env.open_case()

    add(env, "disk_A")
    add(env, "disk_B")

    [dialog] = env.dialogs
    assert dialog.label_edit.text() == "suspect_2"
    assert 'already has an evidence named "suspect"' in dialog.message_label.text()
    assert new_evidences(env) == [
        ("suspect", str(env.images["disk_A"])),
        ("suspect_2", str(env.images["disk_B"])),
    ]
    first, second = evidence_folder(env, "suspect"), evidence_folder(env, "suspect_2")
    assert first != second
    assert (first / "evidence_suspect.sqlite").exists()
    assert (second / "evidence_suspect-2.sqlite").exists()
    # The tab is named like the evidence, not like the file of the first one
    assert env.window.main_tabs.tabText(3) == "suspect_2"
    assert env.warnings == []


def test_both_images_in_one_selection(env):
    env.open_case()

    add(env, "disk_A", "disk_B", "disk_C")

    assert [dialog.label_edit.text() for dialog in env.dialogs] == ["suspect_2", "suspect_3"]
    assert [label for label, _ in new_evidences(env)] == ["suspect", "suspect_2", "suspect_3"]


def test_the_proposed_name_can_be_changed_and_a_taken_one_is_refused(env):
    env.open_case()
    add(env, "disk_A")

    env.choice["label"] = "SUSPECT"
    add(env, "disk_B")
    assert "already has an evidence with this name" in env.dialogs[-1].problem_label.text()
    assert [label for label, _ in new_evidences(env)] == ["suspect"]

    env.choice["label"] = "bench_evidence_1"  # the evidence of the fixture case
    add(env, "disk_B")
    assert [label for label, _ in new_evidences(env)] == ["suspect"]

    env.choice["label"] = "Laptop B"
    add(env, "disk_B")
    assert [label for label, _ in new_evidences(env)] == ["suspect", "Laptop B"]
    assert env.warnings == []


def test_cancel_skips_the_image_and_the_next_one_is_added(env):
    env.open_case()
    add(env, "disk_A")
    tabs = env.window.main_tabs.count()
    env.choice["accept"] = False
    env.images["other"] = env.images["disk_C"].with_name("other.E01")
    env.images["other"].write_bytes(EWF_BYTES)

    add(env, "disk_B", "other")

    assert len(env.dialogs) == 1
    assert [label for label, _ in new_evidences(env)] == ["suspect", "other"]
    assert env.window.main_tabs.count() == tabs + 1
    assert env.warnings == []


def test_the_same_image_added_again_is_named_as_such(env):
    env.open_case()
    add(env, "disk_A")

    env.choice["accept"] = False
    add(env, "disk_A")
    [dialog] = env.dialogs
    assert dialog.message_label.text() == (
        'This image is already an evidence of the case, named "suspect". '
        "Add it again as another evidence, under another name?"
    )
    assert [label for label, _ in new_evidences(env)] == ["suspect"]

    env.choice["accept"] = True
    add(env, "disk_A")
    assert new_evidences(env) == [
        ("suspect", str(env.images["disk_A"])),
        ("suspect_2", str(env.images["disk_A"])),
    ]


def test_the_same_image_is_asked_for_also_when_its_file_name_is_free(env):
    insert_rows(env, [("Laptop", env.images["disk_A"])])  # the image, under another name
    env.open_case()

    env.choice["accept"] = False
    add(env, "disk_A")

    [dialog] = env.dialogs
    assert 'already an evidence of the case, named "Laptop"' in dialog.message_label.text()
    # Its file name is free: it is proposed
    assert dialog.label_edit.text() == "suspect"
    assert [label for label, _ in new_evidences(env)] == ["Laptop"]


@pytest.mark.parametrize("file_name", ["___.E01", "диск.E01"])
def test_a_file_name_without_a_letter_or_digit_is_asked_for(env, file_name):
    """Such a name names no folder: the dialog asks, without a proposal of its own."""
    env.open_case()
    image = env.images["disk_C"].with_name(file_name)
    image.write_bytes(EWF_BYTES)
    env.images["no_slug"] = image
    tabs = env.window.main_tabs.count()

    env.choice["accept"] = False
    add(env, "no_slug")

    [dialog] = env.dialogs
    assert dialog.message_label.text() == NO_SLUG_TEXT
    assert dialog.label_edit.text() == image.stem
    assert dialog.add_button.isEnabled() is False
    assert dialog.problem_label.text() == "The evidence name needs at least one letter or digit (a-z, 0-9)."
    assert new_evidences(env) == []
    assert env.window.main_tabs.count() == tabs

    env.choice.update(accept=True, label="Disk C")
    add(env, "no_slug")

    assert new_evidences(env) == [("Disk C", str(image))]
    assert (evidence_folder(env, "Disk C") / "evidence_disk-c.sqlite").exists()
    assert env.window.main_tabs.count() == tabs + 1
    assert env.window.main_tabs.tabText(tabs) == "Disk C"
    assert env.warnings == []


def test_the_write_refuses_a_taken_name_that_passed_the_dialog(env):
    """The check where the row is written, for a way that skips the dialog."""
    env.open_case()
    add(env, "disk_A")
    env.monkeypatch.setattr(main_module.MainWindow, "_image_evidence_label", lambda self, path: "Suspect")
    tabs = env.window.main_tabs.count()

    add(env, "disk_B")

    assert [label for label, _ in new_evidences(env)] == ["suspect"]
    [(title, text)] = env.warnings
    assert title == "Adding Evidence Failed"
    assert "Could not add suspect.E01 to the case" in text
    assert "already has an evidence named 'suspect'" in text
    assert env.window.main_tabs.count() == tabs


def test_a_case_with_two_rows_of_one_name_opens_and_takes_new_evidence(env):
    """An earlier version could write two rows of one name: the case still opens."""
    insert_rows(env, [("suspect", env.images["disk_A"]), ("suspect", env.images["disk_B"])])

    window = env.open_case()
    assert window.main_tabs.count() == 4
    assert [window.main_tabs.tabText(index) for index in (2, 3)] == ["suspect", "suspect"]

    add(env, "disk_C")

    assert env.dialogs[-1].label_edit.text() == "suspect_2"
    assert [label for label, _ in new_evidences(env)] == ["suspect", "suspect", "suspect_2"]
    assert env.warnings == []
