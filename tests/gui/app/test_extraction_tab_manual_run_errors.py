"""Run Extraction shows why a run ended with an error (issue #153).

An extractor that cannot finish its discovery reports the reason with
``on_error`` and returns ``False``; it no longer raises. A run started with
**Run Extraction** in the Extraction tab showed only "X extraction failed."
in the log panel then, without the reason and without a message box (the
same was true for "File list required"). Now:

- the reason goes to the log panel, and one message box names the extractor
  and the reason;
- a run that reports nothing shows no message box;
- a run that Cancel reached says so in the log panel and shows no message
  box, whatever the extractor returned (#190);
- a run that raises shows one message box, also when it reported a reason
  before.

The extractor runs through the real ``ExtractionWorker``; its
``run_extraction`` is replaced.
"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtWidgets import QMessageBox

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.extraction import ExtractionTab
from core.audit_logging import AuditLogger
from core.evidence_fs import PyEwfTskFS

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 20000
EWF_PATHS = [Path("/evidence/image.E01")]
EXTRACTOR = "chromium_cookies"
TITLE = "File list discovery failed"
REASON = "File list discovery for cookie databases failed (KeyError): 'browser'"


def fake_ewf_fs() -> PyEwfTskFS:
    """EWF evidence that passes isinstance() without opening an image."""
    fs = object.__new__(PyEwfTskFS)
    fs.ewf_paths = list(EWF_PATHS)
    return fs


@pytest.fixture
def boxes(monkeypatch):
    """Records message boxes."""
    shown: list[tuple] = []

    def record(name):
        def box(*args, **kwargs):  # noqa: ARG001
            shown.append((name, args[1], args[2]))
        return staticmethod(box)

    for name in ("warning", "critical", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, record(name))
    monkeypatch.setattr(QMessageBox, "exec", lambda self: pytest.fail("unexpected QMessageBox.exec"))
    return shown


@pytest.fixture
def env(case_context, boxes, monkeypatch):
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)
    discard_case_stats_cache(case_context.case_db_path)
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    audit = AuditLogger()
    audit.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    yield SimpleNamespace(ctx=case_context, data=data, audit=audit, boxes=boxes)
    audit.close()
    data.close()
    case_context.manager.close_all()
    discard_case_stats_cache(case_context.case_db_path)


@pytest.fixture
def tab(qtbot, env):
    tab = ExtractionTab(env.ctx.evidence_id, env.data)
    qtbot.addWidget(tab)
    tab.set_current_case(
        case=SimpleNamespace(
            workspace_dir=str(env.ctx.case_dir), database_path=str(env.ctx.case_db_path)
        ),
        evidence={
            "id": env.ctx.evidence_id,
            "label": env.ctx.evidence_label,
            "source_path": str(EWF_PATHS[0]),
        },
        evidence_fs=fake_ewf_fs(),
        db_manager=env.ctx.manager,
        audit_logger=env.audit,
    )
    yield tab
    tab.shutdown()


def run_manually(tab, qtbot, monkeypatch, run_extraction) -> list[str]:
    """Run Extraction with ``run_extraction`` in place of the extractor's; the log panel."""
    extractor = tab.registry.get(EXTRACTOR)
    monkeypatch.setattr(type(extractor), "run_extraction", run_extraction)
    log: list[str] = []
    tab.log_message.connect(lambda _evidence_id, message: log.append(message))
    finished: list[bool] = []
    tab.extraction_finished.connect(lambda _name, ok, _message: finished.append(ok))

    tab._run_extraction(extractor)
    worker = tab._active_workers[EXTRACTOR]
    # The tab drops the worker before its thread has ended; wait for both.
    qtbot.waitUntil(
        lambda: bool(finished) and not tab._active_workers and worker.isFinished(),
        timeout=TIMEOUT_MS,
    )
    worker.wait()
    # Signals of the worker that are still queued
    qtbot.wait(50)
    return log


def critical_boxes(env) -> list[tuple]:
    return [box for box in env.boxes if box[0] == "critical"]


def test_reported_reason_is_shown_in_the_log_panel_and_one_message_box(tab, env, qtbot, monkeypatch):
    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG001
        callbacks.on_error(TITLE, REASON)
        return False

    log = run_manually(tab, qtbot, monkeypatch, run_extraction)

    assert f"[{EXTRACTOR}] {TITLE}: {REASON}" in log
    assert "Chromium Cookies extraction failed." in log
    assert critical_boxes(env) == [
        ("critical", "Extraction Failed", f"Chromium Cookies failed:\n\n{TITLE}: {REASON}"),
    ]
    assert len(env.boxes) == 1


def test_run_without_a_reported_error_shows_no_message_box(tab, env, qtbot, monkeypatch):
    """The run ends False without on_error."""
    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG001
        return False

    log = run_manually(tab, qtbot, monkeypatch, run_extraction)

    assert "Chromium Cookies extraction failed." in log
    assert env.boxes == []


CANCELLED_LINE = "Chromium Cookies extraction cancelled; its output is not reused or ingested."


@pytest.mark.parametrize("returned", [False, True])
def test_a_cancelled_run_says_cancelled_and_shows_no_message_box(tab, env, qtbot, monkeypatch, returned):
    """A cancel (#190): also a run that returns True after it is no success."""
    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG001
        callbacks.cancel()
        return returned

    log = run_manually(tab, qtbot, monkeypatch, run_extraction)

    assert CANCELLED_LINE in log
    assert "Chromium Cookies extraction completed successfully." not in log
    assert env.boxes == []


def test_a_cancelled_run_that_reported_an_error_shows_no_message_box(tab, env, qtbot, monkeypatch):
    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG001
        callbacks.cancel()
        callbacks.on_error(TITLE, REASON)
        raise KeyError("browser")

    log = run_manually(tab, qtbot, monkeypatch, run_extraction)

    assert CANCELLED_LINE in log
    # The reason it reported is in the log panel, without a box
    assert f"[{EXTRACTOR}] {TITLE}: {REASON}" in log
    assert env.boxes == []


@pytest.mark.parametrize("reported", [False, True], ids=["raises", "reports-then-raises"])
def test_run_that_raises_shows_one_message_box(tab, env, qtbot, monkeypatch, reported):
    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG001
        if reported:
            callbacks.on_error(TITLE, REASON)
        raise KeyError("browser")

    log = run_manually(tab, qtbot, monkeypatch, run_extraction)

    boxes = critical_boxes(env)
    assert len(boxes) == 1
    assert len(env.boxes) == 1
    assert boxes[0][1] == "Extraction Failed"
    assert boxes[0][2].startswith("Chromium Cookies failed:\n\nKeyError: 'browser'")
    assert (f"[{EXTRACTOR}] {TITLE}: {REASON}" in log) is reported
