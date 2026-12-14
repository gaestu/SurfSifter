"""The Run All summary of the Extraction tab shows partial runs (issue #107).

The worker is not run: ``_on_run_all_finished`` is called with its result,
as the ``batch_finished`` signal would.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtWidgets import QMessageBox

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.extraction import ExtractionTab
from app.services.batch_summary import PARTIAL_HINT
from core.audit_logging import AuditLogger
from core.evidence_fs import PyEwfTskFS

pytestmark = pytest.mark.gui_offscreen

EWF_PATHS = [Path("/evidence/image.E01")]


class _FakeWorker:
    def wait(self):
        return True

    def deleteLater(self):  # noqa: N802
        pass


class _FakeProgress:
    def close(self):
        pass


@pytest.fixture
def tab(qtbot, case_context, monkeypatch):
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)
    discard_case_stats_cache(case_context.case_db_path)
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    audit = AuditLogger()
    audit.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    fs = object.__new__(PyEwfTskFS)
    fs.ewf_paths = list(EWF_PATHS)

    tab = ExtractionTab(case_context.evidence_id, data)
    qtbot.addWidget(tab)
    tab.set_current_case(
        case=SimpleNamespace(
            workspace_dir=str(case_context.case_dir), database_path=str(case_context.case_db_path)
        ),
        evidence={
            "id": case_context.evidence_id,
            "label": case_context.evidence_label,
            "source_path": str(EWF_PATHS[0]),
        },
        evidence_fs=fs,
        db_manager=case_context.manager,
        audit_logger=audit,
    )
    yield tab
    tab.shutdown()
    audit.close()
    data.close()
    case_context.manager.close_all()
    discard_case_stats_cache(case_context.case_db_path)


@pytest.fixture
def shown(monkeypatch):
    """Records the message boxes shown with exec()."""
    boxes: list[dict] = []

    def record(box):
        boxes.append({
            "title": box.windowTitle(),
            "icon": box.icon(),
            "text": box.text(),
            "informative": box.informativeText(),
            "details": box.detailedText(),
        })
        return 0

    monkeypatch.setattr(QMessageBox, "exec", record)
    return boxes


def finish(tab, *result):
    tab._run_all_progress = _FakeProgress()
    tab._run_all_worker = _FakeWorker()
    tab._on_run_all_finished(*result)


def test_partial_runs_are_shown_as_partial(tab, shown, qtbot):
    changed = []
    tab.data_changed.connect(lambda: changed.append(True))

    finish(tab, ["Chromium History"], ["File List", "Firefox Cookies"], [], [], False, [])

    assert len(shown) == 1
    box = shown[0]
    assert box["title"] == "Run All Complete"
    assert box["icon"] == QMessageBox.Warning
    assert box["text"] == "Run All completed with warnings."
    assert box["informative"] == "Succeeded: 1 | Partial: 2 | Skipped: 0 | Failed: 0"
    assert "⚠️ Partial (2):\n   • File List\n   • Firefox Cookies\n" in box["details"]
    assert PARTIAL_HINT in box["details"]
    assert changed == [True]


def test_only_partial_runs_still_refresh_the_data(tab, shown, qtbot):
    changed = []
    tab.data_changed.connect(lambda: changed.append(True))

    finish(tab, [], ["File List"], [], [], False, [])

    assert shown[0]["text"] == "Run All completed with warnings."
    assert changed == [True]


def test_batch_without_partial_runs_is_unchanged(tab, shown, qtbot):
    finish(tab, ["File List"], [], [], [], False, [])

    box = shown[0]
    assert box["icon"] == QMessageBox.Information
    assert box["text"] == "Run All completed successfully."
    assert box["informative"] == "Succeeded: 1 | Skipped: 0 | Failed: 0"
    assert "Partial" not in box["details"]
