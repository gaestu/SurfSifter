"""The process_log rows of Run All (issue #168).

One run id per extractor run: the extraction row, the manifest, the
statistics and the ingestion row of an extractor carry the same id; the
batch id is in ``command``. An extraction that its check refused has a row
of its own (``skipped``, exit code NULL, the reason in ``stderr``); a check
that failed has an ``error`` row. A row is completed once.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.services.workers import ExtractAndIngestWorker
from core.statistics_collector import StatisticsCollector
from extractors._shared.output_reuse import manifest_run_id
from extractors._shared.run_id import is_run_id, run_id_for

REFUSED = "No <b>History</b> files\nin the file list"


class _Extractor:
    """Writes a manifest and statistics under the run id of its config."""

    def __init__(
        self, name: str, output_dir: Path, *, refuse: bool = False, check_raises: bool = False,
        refuse_ingestion: bool = False,
    ):
        self.metadata = SimpleNamespace(
            name=name, display_name=name.upper(), can_extract=True, can_ingest=True
        )
        self._output_dir = output_dir
        self._refuse = refuse
        self._check_raises = check_raises
        self._refuse_ingestion = refuse_ingestion
        self.ingested_run_ids: list[str] = []
        self.extracted = 0

    def can_run_extraction(self, evidence_fs):  # noqa: ARG002
        if self._check_raises:
            raise ValueError("broken check")
        return (False, REFUSED) if self._refuse else (True, "")

    def can_run_ingestion(self, output_dir):  # noqa: ARG002
        return (False, REFUSED) if self._refuse_ingestion else (True, "")

    def get_output_dir(self, case_root, evidence_label, config=None):  # noqa: ARG002
        return self._output_dir

    def has_existing_output(self, output_dir):
        return (output_dir / "manifest.json").exists()

    def output_run_id(self, output_dir):
        return manifest_run_id(output_dir)

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.extracted += 1
        run_id = run_id_for(config)
        stats = StatisticsCollector.instance()
        stats.start_run(config["evidence_id"], config["evidence_label"], self.metadata.name, run_id)
        stats.report_discovered(config["evidence_id"], self.metadata.name, files=3)
        stats.finish_run(config["evidence_id"], self.metadata.name, status="success")
        (output_dir / "manifest.json").write_text(
            json.dumps({"run_id": run_id, "status": "ok", "files": []})
        )
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        self.ingested_run_ids.append(config.get("run_id"))
        return {"rows": 2}


@pytest.fixture
def evidence_logger(case_context):
    from core.audit_logging import EvidenceLogger

    # The evidence database with its tables, as the Extraction tab makes sure
    case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label).close()
    logger = EvidenceLogger(
        case_context.case_dir,
        case_context.evidence_id,
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
    )
    yield logger
    logger.close()


@pytest.fixture
def statistics(case_context):
    StatisticsCollector.reset()
    yield StatisticsCollector.install(case_context.manager)
    StatisticsCollector.reset()


def _run(case_context, tmp_path, extractors, evidence_logger):
    worker = ExtractAndIngestWorker(
        extractors=extractors,
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
        evidence_logger=evidence_logger,
    )
    worker.run()
    return worker


def _rows(case_context) -> list[dict]:
    path = case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [
            dict(row) for row in conn.execute(
                "SELECT task, command, run_id, exit_code, status, stderr, records_extracted, "
                "records_ingested, finished_at_utc FROM process_log WHERE task LIKE 'extract:%' "
                "ORDER BY id"
            )
        ]
    finally:
        conn.close()


def test_one_run_id_per_extractor_run_and_the_batch_id_in_command(
    case_context, tmp_path, qtbot, evidence_logger, statistics  # noqa: ARG001
):
    first = _Extractor("first", tmp_path / "first")
    second = _Extractor("second", tmp_path / "second")
    worker = _run(case_context, tmp_path, [first, second], evidence_logger)

    rows = {row["task"]: row for row in _rows(case_context)}
    assert set(rows) == {
        "extract:first", "extract:second", "extract:first:ingest", "extract:second:ingest"
    }
    run_ids = set()
    for extractor in (first, second):
        name = extractor.metadata.name
        extraction, ingestion = rows[f"extract:{name}"], rows[f"extract:{name}:ingest"]
        manifest = json.loads((tmp_path / name / "manifest.json").read_text())
        run_id = manifest["run_id"]
        assert is_run_id(run_id)
        assert extraction["run_id"] == ingestion["run_id"] == run_id
        assert extractor.ingested_run_ids == [run_id]
        assert statistics.get_stats(case_context.evidence_id, name).run_id == run_id
        # Each count on the row of its step
        assert (extraction["records_extracted"], extraction["records_ingested"]) == (3, None)
        assert (ingestion["records_extracted"], ingestion["records_ingested"]) == (None, 2)
        assert extraction["status"] == ingestion["status"] == "success"
        for row in (extraction, ingestion):
            assert row["command"] == f"batch_id={worker.batch_id}"
            assert row["finished_at_utc"] is not None
        run_ids.add(run_id)
    # Not the batch id, and not one id for the batch
    assert len(run_ids) == 2 and worker.batch_id not in run_ids


def test_a_refused_extraction_has_a_row_with_its_reason(
    case_context, tmp_path, qtbot, evidence_logger, statistics  # noqa: ARG001
):
    refused = _Extractor("refused", tmp_path / "refused", refuse=True)
    broken = _Extractor("broken", tmp_path / "broken", check_raises=True)
    good = _Extractor("good", tmp_path / "good")
    worker = _run(case_context, tmp_path, [refused, broken, good], evidence_logger)

    rows = {row["task"]: row for row in _rows(case_context)}
    skipped = rows["extract:refused"]
    assert skipped["status"] == "skipped"
    assert skipped["exit_code"] is None
    # As it is stored: the reason is not changed for a row
    assert skipped["stderr"] == REFUSED
    assert is_run_id(skipped["run_id"])
    assert skipped["command"] == f"batch_id={worker.batch_id}"
    assert skipped["finished_at_utc"] is not None
    error = rows["extract:broken"]
    assert error["status"] == "error" and error["exit_code"] == 1
    assert "broken check" in error["stderr"]
    # No ingestion of the output of a run that did not run
    assert "extract:refused:ingest" not in rows and "extract:broken:ingest" not in rows
    assert rows["extract:good:ingest"]["status"] == "success"
    assert refused.ingested_run_ids == [] and broken.ingested_run_ids == []


def test_a_reused_output_is_ingested_under_the_run_id_of_its_run(
    case_context, tmp_path, qtbot, evidence_logger, statistics  # noqa: ARG001
):
    extractor = _Extractor("first", tmp_path / "first")
    _run(case_context, tmp_path, [extractor], evidence_logger)
    first_rows = _rows(case_context)
    run_id = json.loads((tmp_path / "first" / "manifest.json").read_text())["run_id"]

    # Run All again: the output is reused, not extracted again
    worker = _run(case_context, tmp_path, [extractor], evidence_logger)

    assert extractor.extracted == 1
    rows = _rows(case_context)
    # The rows of the first run are as they were
    assert rows[: len(first_rows)] == first_rows
    assert extractor.ingested_run_ids == [run_id, run_id]
    new_rows = rows[len(first_rows):]
    assert [row["task"] for row in new_rows] == ["extract:first", "extract:first:ingest"]
    assert all(row["run_id"] == run_id for row in new_rows)
    assert new_rows[0]["command"] == (
        f"batch_id={worker.batch_id}; the output of the run was reused, not extracted again"
    )


def test_a_refused_ingestion_has_a_row_with_the_run_id_of_its_extraction(
    case_context, tmp_path, qtbot, evidence_logger, statistics  # noqa: ARG001
):
    extractor = _Extractor("first", tmp_path / "first", refuse_ingestion=True)
    worker = _run(case_context, tmp_path, [extractor], evidence_logger)

    rows = {row["task"]: row for row in _rows(case_context)}
    run_id = json.loads((tmp_path / "first" / "manifest.json").read_text())["run_id"]
    refused = rows["extract:first:ingest"]
    assert (refused["status"], refused["exit_code"], refused["stderr"]) == ("skipped", None, REFUSED)
    assert refused["run_id"] == rows["extract:first"]["run_id"] == run_id
    assert refused["command"] == f"batch_id={worker.batch_id}"
    assert extractor.ingested_run_ids == []


def test_the_case_wide_run_gives_every_evidence_its_batch_id(monkeypatch, tmp_path, qtbot):  # noqa: ARG001
    """One batch id for the run over all evidences, in the rows of each (#168)."""
    import extractors
    from app.services.workers import CaseWideExtractAndIngestWorker

    extractor = _Extractor("first", tmp_path / "first")
    monkeypatch.setattr(
        extractors, "ExtractorRegistry", lambda: SimpleNamespace(get={"first": extractor}.get)
    )
    batch_ids: list = []

    def batch(self):
        batch_ids.append((self.evidence_id, self.batch_id))
        self.batch_finished.emit([], [], [], [], False, [])

    monkeypatch.setattr(ExtractAndIngestWorker, "_run_batch", batch)
    case_data = SimpleNamespace(
        get_evidence=lambda eid: {"id": eid, "label": f"EV{eid}", "source_path": ""}
    )
    worker = CaseWideExtractAndIngestWorker(
        evidence_ids=[1, 2],
        extractor_names=["first"],
        extractor_configs=None,
        case_data=case_data,
        case_path=tmp_path,
        db_manager=None,
    )
    worker.run()

    assert [evidence_id for evidence_id, _ in batch_ids] == [1, 2]
    assert batch_ids[0][1] == batch_ids[1][1]
    assert is_run_id(batch_ids[0][1])
