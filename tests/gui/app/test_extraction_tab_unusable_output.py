"""Run Extraction and Ingest Results after a run that ended with an error (issue #96).

In the Extraction tab:

- **Run Extraction** asks about overwriting only output that a run would
  reuse. Output of a run that ended with ``error`` or ``cancelled`` is deleted
  without asking before the run starts, and the deletion is written to the
  evidence log. A folder without ``manifest.json`` (for example the partial
  manifest from which Chromium Cache resumes an interrupted run) is left as
  it is.
- **Ingest Results** refuses output of a run that ended with ``error`` or
  ``cancelled``, also for an extractor that reads another extractor's folder
  (IE History reads the IE WebCache output).

The worker is not started: creating it raises ``_Started``.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtWidgets import QMessageBox

import app.features.extraction.tab as tab_module
from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.extraction import ExtractionTab
from core.audit_logging import AuditLogger
from core.database import slugify_label
from core.evidence_fs import PyEwfTskFS

pytestmark = pytest.mark.gui_offscreen

EWF_PATHS = [Path("/evidence/image.E01")]


class _Started(Exception):
    """The run got as far as creating its worker."""


def fake_ewf_fs() -> PyEwfTskFS:
    fs = object.__new__(PyEwfTskFS)
    fs.ewf_paths = list(EWF_PATHS)
    return fs


@pytest.fixture
def boxes(monkeypatch):
    """Records message boxes; a question is answered with No."""
    shown: list[tuple] = []

    def record(name, answer=None):
        def box(*args, **kwargs):  # noqa: ARG001
            shown.append((name, args[1], args[2]))
            return answer
        return staticmethod(box)

    for name in ("warning", "critical", "information"):
        monkeypatch.setattr(QMessageBox, name, record(name))
    monkeypatch.setattr(QMessageBox, "question", record("question", QMessageBox.No))
    return shown


@pytest.fixture
def env(case_context, boxes, monkeypatch):
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)
    discard_case_stats_cache(case_context.case_db_path)
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    audit = AuditLogger()
    audit.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    evidence_dir = (
        case_context.case_dir / "evidences"
        / slugify_label(case_context.evidence_label, case_context.evidence_id)
    )
    yield SimpleNamespace(
        ctx=case_context,
        data=data,
        audit=audit,
        boxes=boxes,
        evidence_dir=evidence_dir,
        evidence_log=case_context.case_dir / "logs" / f"evidence_{case_context.evidence_id}.log",
    )
    audit.close()
    data.close()
    case_context.manager.close_all()
    discard_case_stats_cache(case_context.case_db_path)


@pytest.fixture
def tab(qtbot, env, monkeypatch):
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

    def started(*args, **kwargs):  # noqa: ARG001
        raise _Started()

    monkeypatch.setattr(tab, "_create_extraction_worker", started)
    monkeypatch.setattr(tab_module, "IngestionWorker", started)
    yield tab
    tab.shutdown()


def earlier_run(output_dir: Path, status, *, folder: Path = None) -> None:
    """Output of an earlier run: its manifest and a file it copied."""
    folder = folder or output_dir
    folder.mkdir(parents=True, exist_ok=True)
    manifest = {"run_id": "earlier", "files": [{"extracted_path": "copied.bin"}]}
    if status is not None:
        manifest["status"] = status
    (folder / "manifest.json").write_text(json.dumps(manifest))
    (folder / "copied.bin").write_bytes(b"from the earlier run")


def contents(folder: Path) -> list[str]:
    return sorted(str(p.relative_to(folder)) for p in folder.rglob("*"))


# ---------------------------------------------------------------------------
# Run Extraction
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_output_of_error_run_is_deleted_without_asking(tab, env, status):
    extractor = tab.registry.get("ie_dom_storage")
    output_dir = env.evidence_dir / "ie_dom_storage"
    earlier_run(output_dir, status)
    log: list[str] = []
    tab.log_message.connect(lambda _evidence_id, message: log.append(message))

    with pytest.raises(_Started):
        tab._run_extraction(extractor)

    assert env.boxes == []
    assert output_dir.is_dir()
    assert contents(output_dir) == []
    expected = (
        f"Output of the last run was not reused (status: {status}, run_id: earlier, 1 file); "
        "deleted ie_dom_storage"
    )
    assert any(expected in line for line in log), log
    assert expected in env.evidence_log.read_text()


def test_reusable_output_is_asked_about(tab, env):
    extractor = tab.registry.get("ie_dom_storage")
    output_dir = env.evidence_dir / "ie_dom_storage"
    earlier_run(output_dir, "partial")

    tab._run_extraction(extractor)  # answered with No: not started

    assert [box[:2] for box in env.boxes] == [("question", "Output Files Exist")]
    assert contents(output_dir) == ["copied.bin", "manifest.json"]


def test_folder_without_manifest_is_kept(tab, env):
    """Chromium Cache resumes an interrupted run from manifest.partial.json."""
    extractor = tab.registry.get("cache_simple")
    output_dir = env.evidence_dir / "cache_simple"
    run_dir = output_dir / "20261201T090000_abcd1234"
    run_dir.mkdir(parents=True)
    (run_dir / "manifest.partial.json").write_text(json.dumps({"status": "in_progress"}))

    with pytest.raises(_Started):
        tab._run_extraction(extractor)

    assert env.boxes == []
    assert contents(output_dir) == [run_dir.name, f"{run_dir.name}/manifest.partial.json"]


def test_error_run_in_a_run_folder_is_deleted(tab, env):
    """Chromium Cache keeps one folder per run."""
    extractor = tab.registry.get("cache_simple")
    output_dir = env.evidence_dir / "cache_simple"
    earlier_run(output_dir, "error", folder=output_dir / "20261201T090000_abcd1234")

    with pytest.raises(_Started):
        tab._run_extraction(extractor)

    assert env.boxes == []
    assert contents(output_dir) == []


# ---------------------------------------------------------------------------
# Ingest Results
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_ingest_results_refuses_output_of_error_run(tab, env, status):
    extractor = tab.registry.get("ie_dom_storage")
    earlier_run(env.evidence_dir / "ie_dom_storage", status)

    tab._run_ingestion(extractor)  # does not reach the worker

    assert env.boxes == [(
        "warning",
        "Cannot Run Ingestion",
        f"The last extraction of {extractor.metadata.display_name} ended with status "
        f"'{status}'. Run the extraction again.",
    )]


def test_ingest_results_names_the_reason(tab, env):
    extractor = tab.registry.get("chromium_sessions")
    output_dir = env.evidence_dir / "chromium_sessions"
    output_dir.mkdir(parents=True)
    (output_dir / "manifest.json").write_text(json.dumps({
        "status": "error",
        "notes": ["File list discovery for session files failed (database error): database is locked"],
    }))

    tab._run_ingestion(extractor)

    assert len(env.boxes) == 1
    assert env.boxes[0][2].endswith(
        "Run the extraction again.\n\nReason: File list discovery for session files failed "
        "(database error): database is locked"
    )


def test_ingest_results_refuses_shared_folder_of_error_run(tab, env):
    """IE History ingests the output of IE WebCache."""
    extractor = tab.registry.get("ie_history")
    earlier_run(env.evidence_dir / "ie_webcache", "error")

    tab._run_ingestion(extractor)

    assert len(env.boxes) == 1
    assert env.boxes[0][:2] == ("warning", "Cannot Run Ingestion")
    assert "ended with status 'error'" in env.boxes[0][2]


def test_ingest_results_accepts_partial_output(tab, env, monkeypatch):
    extractor = tab.registry.get("ie_dom_storage")
    earlier_run(env.evidence_dir / "ie_dom_storage", "partial")
    monkeypatch.setattr(extractor, "_check_existing_data", lambda *args: {}, raising=False)

    with pytest.raises(_Started):
        tab._run_ingestion(extractor)

    assert env.boxes == []
