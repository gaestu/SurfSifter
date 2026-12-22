"""Skip if exists asks for the rows of the extractor itself (issue #189).

The mode had a table of its own with the names of old extractors: of the
registered ones only ``cache_simple`` and ``bulk_extractor`` were in it, so
every other extractor was ingested again, and these two were skipped when
another extractor had written into the same table. The question is now the
one of the ingestion frame: has the extractor rows in the tables it declares.
"""
from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from app.services.workers import ExtractAndIngestWorker
from extractors._shared.ingestion_frame import earlier_artifact_rows
from core.statistics_collector import StatisticsCollector
from tests.extractors.reingest_fixtures._base import registry
from tests.extractors.test_reingest_all_extractors import (  # noqa: F401  (fixtures)
    EVIDENCE_ID,
    Run,
    _seed_rows,
    evidence_conn,
    evidence_db,
    template_case,
)

# Notes about a run and the list of its files: an ingestion that left only
# these has read nothing
NO_ARTIFACTS = {"extraction_warnings", "extracted_files", "browser_cache_inventory"}


@pytest.mark.parametrize("name", [
    name for name in sorted(registry().list_names()) if registry().get(name).metadata.can_ingest
])
def test_only_rows_of_the_extractor_itself_count(name, evidence_conn):
    extractor = registry().get(name)
    seeded, _failed = _seed_rows(evidence_conn, extractor)
    own = {
        table: ids for (table, kind), ids in seeded.items()
        if kind == "own_earlier_run" and table in extractor.ingestion_tables_for({}) and ids
    }

    found = earlier_artifact_rows(extractor, evidence_conn, EVIDENCE_ID, {})
    assert set(found) == set(own) - NO_ARTIFACTS

    for table, ids in own.items():
        if table not in NO_ARTIFACTS:
            evidence_conn.executemany(f'DELETE FROM "{table}" WHERE rowid = ?', [(row_id,) for row_id in ids])
    # What is left: rows of other extractors in the same tables, rows of
    # another evidence, and the notes about a run
    assert earlier_artifact_rows(extractor, evidence_conn, EVIDENCE_ID, {}) == {}


class _Extractor:
    """A history extractor with a finished run."""

    ingestion_tables = ("browser_history", "browser_cache_inventory")

    def __init__(self, output_dir, status="ok"):
        self.metadata = SimpleNamespace(
            name="chromium_history", display_name="Chromium History", can_extract=True, can_ingest=True
        )
        self._output_dir = output_dir
        output_dir.mkdir()
        (output_dir / "manifest.json").write_text(json.dumps({"status": status, "files": []}))
        self.extracted = 0
        self.ingested = 0

    def can_run_extraction(self, evidence_fs):  # noqa: ARG002
        return True, ""

    def can_run_ingestion(self, output_dir):  # noqa: ARG002
        return True, ""

    def get_output_dir(self, case_root, evidence_label, config=None):  # noqa: ARG002
        return self._output_dir

    def has_existing_output(self, output_dir):  # noqa: ARG002
        return True

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.extracted += 1
        (output_dir / "manifest.json").write_text(json.dumps({"status": "ok", "files": []}))
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        self.ingested += 1
        return {"records": 0}


@pytest.fixture
def evidence_logger(case_context):
    from core.audit_logging import EvidenceLogger

    logger = EvidenceLogger(
        case_context.case_dir,
        case_context.evidence_id,
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label),
    )
    yield logger
    logger.close()


@pytest.fixture
def collector(case_context, monkeypatch):
    monkeypatch.setattr(StatisticsCollector, "_instance", None)
    monkeypatch.setattr(StatisticsCollector, "_initialized", False)
    yield StatisticsCollector.install(case_context.manager)
    StatisticsCollector.reset()


def _statistics(collector, case_context, ingestion):
    """The statistics of an extraction and, unless ``ingestion`` is None, of its ingestion."""
    evidence, name = (case_context.evidence_id, case_context.evidence_label), "chromium_history"
    collector.start_run(*evidence, name, "r0")
    collector.finish_run(evidence[0], name, "ok")
    if ingestion is not None:
        collector.continue_run(*evidence, name, "r0")
        collector.report_ingested(evidence[0], name, records=1)
        collector.report_failed(evidence[0], name, files=3)
        collector.finish_run(evidence[0], name, ingestion)


def _run(case_context, tmp_path, mode, discovered_by, evidence_logger=None, output="ok"):
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    conn.execute(
        "INSERT INTO browser_history (evidence_id, url, browser, run_id, discovered_by) "
        "VALUES (?, 'https://a.example/', 'chrome', 'r0', ?)", (case_context.evidence_id, discovered_by),
    )
    conn.commit()
    extractor = _Extractor(tmp_path / "output", output)
    worker = ExtractAndIngestWorker(
        extractors=[extractor], evidence_fs=None, evidence_source_path=None,
        evidence_id=case_context.evidence_id, evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path, db_manager=case_context.manager, overwrite_mode=mode,
        evidence_logger=evidence_logger,
    )
    finished, log = [], []
    worker.batch_finished.connect(lambda *args: finished.append(args))
    worker.log_message.connect(log.append)
    worker.run()
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    reasons = [row[0] for row in conn.execute(
        "SELECT stderr FROM process_log WHERE extractor_name = 'chromium_history:ingest'"
    )]
    return extractor, finished[0], log, reasons


def test_own_rows_leave_the_ingestion_out(case_context, tmp_path, qtbot, evidence_logger, collector):
    _statistics(collector, case_context, "success")
    extractor, (succeeded, partial, skipped, failed, *_), log, reasons = _run(
        case_context, tmp_path, "skip_existing", "chromium_history:0.5:r0", evidence_logger
    )

    assert extractor.ingested == 0
    assert (succeeded, partial, skipped, failed) == (["Chromium History"], [], [], [])
    # The log says why nothing was ingested, not that the extraction wrote it
    assert any("not ingested: the rows of an earlier ingestion stay" in line for line in log), log
    assert not any("written during extraction" in line for line in log)
    assert any("Data already exists (skip mode)" in str(reason) for reason in reasons), reasons


@pytest.mark.parametrize("earlier", ["error", "cancelled", None])
def test_rows_that_may_be_of_another_output_are_no_success(case_context, tmp_path, qtbot, collector, earlier):
    """The output is reused, but its own ingestion failed, was cancelled or never ran."""
    _statistics(collector, case_context, earlier)

    extractor, (succeeded, partial, skipped, failed, *_), _log, _reasons = _run(
        case_context, tmp_path, "skip_existing", "chromium_history:0.5:r0"
    )

    assert (extractor.extracted, extractor.ingested) == (0, 0)
    assert (succeeded, partial, failed) == ([], [], [])
    assert ("the statistics do not say" if earlier is None else "not of the output that is there now") in skipped[0][1]


def test_the_run_after_an_extraction_that_was_not_ingested_is_no_success(
    case_context, tmp_path, qtbot, collector
):
    """The second run reuses the output the first one extracted and did not ingest."""
    _statistics(collector, case_context, "success")
    for number, output in ((1, "cancelled"), (2, "ok")):
        folder = tmp_path / str(number)
        folder.mkdir()
        if number == 1:
            # What the extractor itself does when it extracts
            collector.start_run(case_context.evidence_id, case_context.evidence_label, "chromium_history", "r1")
            collector.finish_run(case_context.evidence_id, "chromium_history", "ok")
        _extractor, (succeeded, partial, skipped, *_), _log, _reasons = _run(
            case_context, folder, "skip_existing", "chromium_history:0.5:r0", output=output
        )
        assert (succeeded, partial, len(skipped)) == ([], [], 1), number


@pytest.mark.parametrize("mode, discovered_by", [
    ("skip_existing", "firefox_history:0.5:r0"), ("overwrite", "chromium_history:0.5:r0"),
], ids=["rows of another extractor", "mode overwrite"])
def test_otherwise_the_extractor_is_ingested(case_context, tmp_path, qtbot, mode, discovered_by):
    extractor, (succeeded, *_), _log, _reasons = _run(case_context, tmp_path, mode, discovered_by)

    assert extractor.ingested == 1
    assert succeeded == ["Chromium History"]


def test_output_extracted_again_and_not_ingested_is_no_success(case_context, tmp_path, qtbot):
    """The rows are of an earlier run: its output was deleted, what the new one found is not there."""
    extractor, (succeeded, partial, skipped, failed, *_), log, _reasons = _run(
        case_context, tmp_path, "skip_existing", "chromium_history:0.5:r0", output="cancelled"
    )

    assert (extractor.extracted, extractor.ingested) == (1, 0)
    assert (succeeded, partial, failed) == ([], [], [])
    ((name, reason),) = skipped
    assert name == "Chromium History"
    assert "not of the output that is there now" in reason


def test_a_check_that_fails_does_not_replace_the_rows(case_context, tmp_path, qtbot, monkeypatch, evidence_logger):
    def broken(*args):
        raise RuntimeError("database is locked")

    monkeypatch.setattr("app.services.workers.earlier_artifact_rows", broken)

    extractor, (succeeded, _partial, _skipped, failed, *_), _log, reasons = _run(
        case_context, tmp_path, "skip_existing", "chromium_history:0.5:r0", evidence_logger
    )

    assert extractor.ingested == 0 and succeeded == []
    assert "nothing was ingested" in failed[0][1] and "database is locked" in failed[0][1]
    assert any("database is locked" in str(reason) for reason in reasons)


@pytest.mark.parametrize("cached", [True, False], ids=["same session", "case opened again"])
@pytest.mark.parametrize("earlier", ["success", "ok", "partial"])
def test_the_statistics_stay_those_of_the_earlier_ingestion(
    case_context, tmp_path, qtbot, collector, earlier, cached
):
    """The run started a new row of statistics, without the failed files of the earlier ingestion."""
    evidence = (case_context.evidence_id, case_context.evidence_label)
    _statistics(collector, case_context, earlier)

    def stored():
        conn = case_context.manager.get_evidence_conn(*evidence)
        return [tuple(row) for row in conn.execute(
            "SELECT run_id, status, extraction_status, ingestion_status, ingested, failed, started_at, finished_at "
            "FROM extractor_statistics"
        )]

    before = stored()
    if not cached:
        collector._cache.clear()

    _extractor, (succeeded, partial, *_), _log, _reasons = _run(
        case_context, tmp_path, "skip_existing", "chromium_history:0.5:r0"
    )

    assert stored() == before
    # An extractor whose rows are incomplete is not listed as succeeded
    assert (succeeded, partial) == (
        ([], ["Chromium History"]) if earlier == "partial" else (["Chromium History"], [])
    )


def test_an_extractor_that_completes_the_rows_of_others_is_never_left_out(evidence_conn):
    """DPAPI Decrypt writes the decrypted values of cookies and passwords ingested since."""
    extractor = registry().get("system_dpapi_decrypt")
    _seed_rows(evidence_conn, extractor)
    worker = SimpleNamespace(evidence_id=EVIDENCE_ID)

    assert earlier_artifact_rows(extractor, evidence_conn, EVIDENCE_ID, {})
    assert ExtractAndIngestWorker._has_existing_data(worker, extractor, evidence_conn) is False
    others = [name for name in registry().list_names() if registry().get(name).ingestion_completes_other_rows]
    assert others == ["system_dpapi_decrypt"]


# Their ingestion does not reach the statistics: a run that leaves them out
# says that it is not known whether their rows are of the output there is
NOT_REPORTED = {"chromium_embedded_artifacts", "safari_cache", "safari_favicons"}


@pytest.mark.parametrize("name", [
    name for name in sorted(registry().list_names()) if registry().get(name).metadata.can_ingest
])
def test_a_complete_ingestion_is_recorded_as_one(name, tmp_path, evidence_conn, monkeypatch, collector):
    """Else the run would list the extractor under Skipped each time, with a wrong reason."""
    collector.start_run(EVIDENCE_ID, "", name, "r0")
    collector.finish_run(EVIDENCE_ID, name, "ok")
    result, _callbacks = Run(name, tmp_path, evidence_conn, monkeypatch).ingest()
    assert result.status == "success"
    earlier = collector.copy_of_run(EVIDENCE_ID, "", name)

    kept = ExtractAndIngestWorker._keep_earlier_statistics(
        SimpleNamespace(_reused_output={name: earlier}), name
    )

    assert kept == (None if name in NOT_REPORTED else "success")
