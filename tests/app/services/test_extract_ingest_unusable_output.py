"""Run All does not reuse the output of a run that ended with an error (issue #96).

``ExtractAndIngestWorker`` runs **Run All** and, per evidence, the case-wide
run. Output whose manifest says ``error`` or ``cancelled`` is deleted and the
extractor runs again; output that ended ``ok``, ``partial`` or ``skipped`` is
reused as before. Such output is also not ingested.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.workers import ExtractAndIngestWorker
from core.database import slugify_label
from extractors._shared.file_list_discovery import FILE_LIST_REQUIRED_MESSAGE
from tests.fixtures.file_list_discovery import EWF_PATHS, PartitionFS, add_to_file_list

NAME = "fake_unusable_output_extractor"


class _FakeExtractor:
    """Writes an ok manifest when it runs; output is its manifest."""

    def __init__(self, output_dir: Path):
        self.metadata = SimpleNamespace(
            name=NAME, display_name="Fake Extractor", can_extract=True, can_ingest=True
        )
        self._output_dir = output_dir
        self.extracted = 0
        self.ingested = 0
        self.files_seen_at_start: list[str] = []

    def can_run_extraction(self, evidence_fs):  # noqa: ARG002
        return True, ""

    def can_run_ingestion(self, output_dir):
        return (output_dir / "manifest.json").exists(), "No manifest.json found"

    def get_output_dir(self, case_root, evidence_label, config=None):  # noqa: ARG002
        return self._output_dir

    def has_existing_output(self, output_dir):
        return (output_dir / "manifest.json").exists()

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.extracted += 1
        self.files_seen_at_start = sorted(p.name for p in output_dir.iterdir())
        (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": []}))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        self.ingested += 1
        return True


def make_worker(case_context, tmp_path, extractor, evidence_fs=None) -> ExtractAndIngestWorker:
    return ExtractAndIngestWorker(
        extractors=[extractor],
        evidence_fs=evidence_fs,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
    )


def earlier_run(output_dir: Path, status) -> None:
    """Output of an earlier run: its manifest and a file it copied."""
    output_dir.mkdir(parents=True)
    manifest = {"run_id": "earlier", "files": [{"extracted_path": "copied.bin"}]}
    if status is not None:
        manifest["status"] = status
    (output_dir / "manifest.json").write_text(json.dumps(manifest))
    (output_dir / "copied.bin").write_bytes(b"from the earlier run")


@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_error_or_cancelled_run_is_extracted_again(case_context, tmp_path, status):
    output_dir = tmp_path / "output"
    earlier_run(output_dir, status)
    extractor = _FakeExtractor(output_dir)
    worker = make_worker(case_context, tmp_path, extractor)
    log: list[str] = []
    worker.log_message.connect(log.append)

    result = worker._run_single_extraction(extractor, "evid", "run-1")

    assert result == (True, "")
    assert extractor.extracted == 1
    # The new run starts in an empty folder: no file of the earlier run remains
    assert extractor.files_seen_at_start == []
    assert sorted(p.name for p in output_dir.iterdir()) == ["manifest.json"]
    assert json.loads((output_dir / "manifest.json").read_text())["status"] == "ok"
    assert any(
        f"not reused (status: {status}, run_id: earlier, 1 file); "
        "the output folder was deleted with everything in it, to extract again" in line
        for line in log
    ), log


def test_deletion_on_the_second_attempt_is_logged(case_context, tmp_path, monkeypatch):
    output_dir = tmp_path / "output"
    earlier_run(output_dir, "error")
    extractor = _FakeExtractor(output_dir)
    worker = make_worker(case_context, tmp_path, extractor)
    log: list[str] = []
    worker.log_message.connect(log.append)
    import shutil
    real_rmtree = shutil.rmtree
    attempts = []

    def flaky(path, *args, **kwargs):
        attempts.append(path)
        if len(attempts) == 1:
            raise PermissionError("busy")
        real_rmtree(path, *args, **kwargs)

    monkeypatch.setattr("shutil.rmtree", flaky)

    result = worker._run_single_extraction(extractor, "evid", "run-1")

    assert result == (True, "")
    assert extractor.files_seen_at_start == []
    assert any(
        "not reused (status: error, run_id: earlier, 1 file); "
        "the output folder was deleted with everything in it, to extract again" in line
        for line in log
    ), log


def test_output_that_cannot_be_deleted_is_not_extracted_over(case_context, tmp_path, monkeypatch):
    """No file of the earlier run may stay next to the new run's files."""
    output_dir = tmp_path / "output"
    earlier_run(output_dir, "cancelled")
    extractor = _FakeExtractor(output_dir)
    worker = make_worker(case_context, tmp_path, extractor)
    log: list[str] = []
    worker.log_message.connect(log.append)

    def locked(path, *args, **kwargs):  # noqa: ARG001
        raise PermissionError("copied.bin is locked")

    monkeypatch.setattr("shutil.rmtree", locked)

    success, message = worker._run_single_extraction(extractor, "evid", "run-1")

    assert success is False
    assert message == "The output of the last run could not be deleted: copied.bin is locked"
    assert extractor.extracted == 0
    assert (output_dir / "copied.bin").exists()
    assert any(message in line for line in log), log


@pytest.mark.parametrize("status", ["ok", "partial", "skipped", None])
def test_other_runs_are_reused_as_before(case_context, tmp_path, status):
    output_dir = tmp_path / "output"
    earlier_run(output_dir, status)
    extractor = _FakeExtractor(output_dir)
    worker = make_worker(case_context, tmp_path, extractor)

    result = worker._run_single_extraction(extractor, "evid", "run-1")

    assert result == (True, "")
    assert extractor.extracted == 0
    assert (output_dir / "copied.bin").read_bytes() == b"from the earlier run"


@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_error_or_cancelled_output_is_not_ingested(case_context, tmp_path, status):
    output_dir = tmp_path / "output"
    earlier_run(output_dir, status)
    extractor = _FakeExtractor(output_dir)
    worker = make_worker(case_context, tmp_path, extractor)

    result = worker._run_single_ingestion(extractor, "evid", "run-1")

    assert result == (
        None,
        f"The last extraction of Fake Extractor ended with status '{status}'. "
        "Run the extraction again.",
    )
    assert extractor.ingested == 0


def test_skip_reason_has_no_manifest_notes(case_context, tmp_path):
    """run() counts a skip whose reason says "already exists" as a success."""
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "manifest.json").write_text(json.dumps({
        "status": "error", "notes": ["sqlite3.OperationalError: table urls already exists"],
    }))
    extractor = _FakeExtractor(output_dir)
    worker = make_worker(case_context, tmp_path, extractor)

    success, reason = worker._run_single_ingestion(extractor, "evid", "run-1")

    assert success is None
    assert "already exists" not in reason


@pytest.mark.parametrize("status", ["ok", "partial"])
def test_other_output_is_ingested(case_context, tmp_path, status):
    output_dir = tmp_path / "output"
    earlier_run(output_dir, status)
    extractor = _FakeExtractor(output_dir)
    worker = make_worker(case_context, tmp_path, extractor)

    result = worker._run_single_ingestion(extractor, "evid", "run-1")

    assert result == (True, "")
    assert extractor.ingested == 1


def test_run_that_reports_success_for_a_cancelled_run_is_not_ingested(case_context, tmp_path, qtbot):
    """Some extractors (Jump Lists, Firefox HSTS) return True after a cancel."""
    output_dir = tmp_path / "output"
    extractor = _FakeExtractor(output_dir)

    def cancelled_run(evidence_fs, output_dir, config, callbacks):  # noqa: ARG001
        extractor.extracted += 1
        (output_dir / "manifest.json").write_text(json.dumps({"status": "cancelled"}))
        return True

    extractor.run_extraction = cancelled_run
    worker = make_worker(case_context, tmp_path, extractor)
    finished: list[tuple] = []
    worker.batch_finished.connect(lambda *args: finished.append(args))

    worker.run()

    assert extractor.extracted == 1
    assert extractor.ingested == 0
    succeeded, partial, skipped, failed, cancelled, cancelled_extractors = finished[0]
    assert succeeded == [] and partial == [] and failed == [] and cancelled is False
    assert cancelled_extractors == []
    assert skipped == [(
        "Fake Extractor",
        "Ingestion: The last extraction of Fake Extractor ended with status 'cancelled'. "
        "Run the extraction again.",
    )]


# ---------------------------------------------------------------------------
# A real extractor: IE DOM Storage without a file list (the case of the issue)
# ---------------------------------------------------------------------------

def test_ie_extractor_that_stopped_without_file_list_is_extracted_again(
    case_context, extractor_registry, tmp_path
):
    extractor = extractor_registry.get("ie_dom_storage")
    root = tmp_path / "partition1"
    root.mkdir()
    fs = PartitionFS(root, 1, EWF_PATHS)
    workspace = tmp_path / "case"
    output_dir = extractor.get_output_dir(
        workspace, slugify_label(case_context.evidence_label, case_context.evidence_id)
    )

    # First run: no file list, the extractor stops with an error
    worker = make_worker(case_context, workspace, extractor, evidence_fs=fs)
    first = worker._run_single_extraction(extractor, worker_slug(case_context), "run-1")
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert first[0] is False
    assert manifest["status"] == "error"
    assert FILE_LIST_REQUIRED_MESSAGE in manifest["notes"]

    # The investigator creates the file list (here: one unrelated file)
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        add_to_file_list(conn, case_context.evidence_id, "/Windows/notepad.exe", 1)
        conn.commit()
    finally:
        conn.close()

    # Second run (Run All): extracted again, not reused
    worker = make_worker(case_context, workspace, extractor, evidence_fs=fs)
    second = worker._run_single_extraction(extractor, worker_slug(case_context), "run-2")
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] != "error", manifest
    assert second == (True, "")
    assert FILE_LIST_REQUIRED_MESSAGE not in manifest.get("notes", [])


def worker_slug(case_context) -> str:
    return slugify_label(case_context.evidence_label, case_context.evidence_id)
