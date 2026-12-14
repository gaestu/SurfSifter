"""Run All finds the output of extractors with one folder per run (issue #191).

``ExtractAndIngestWorker`` runs **Run All** and, per evidence, the case-wide
run. Before it starts an extractor it decides with
``output_reuse_decision`` whether the output of an earlier run is reused.
Extractors that write one folder per run (Chromium Cache, Firefox Cache,
Safari Cache, Extensions, Favicons, Reading List, Top Sites) have their
manifest in the run folder; the check looked for it in the output folder
only, so they were extracted again at every run. Output that is not reused
is deleted, and the run log and the evidence log say why.

Issue #214: output whose manifest.json of the last run cannot be read or is
not a JSON object is not reused either, for every extractor, and a manifest
that is not an object does not end the batch in ``can_run_ingestion``.
"""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from app.services.workers import ExtractAndIngestWorker
from core.database import get_extractor_statistics_by_name, slugify_label
from core.statistics_collector import StatisticsCollector
from extractors.base import BaseExtractor, ExtractorMetadata

NAME = "run_folder_reuse_extractor"
DISPLAY = "Run Folder Extractor"
OLDER = "20261201T090000_aaaa0000"
NEWER = "20261202T090000_bbbb0000"
URLS = ["https://one.example/", "https://two.example/"]


class _RunFolderExtractor(BaseExtractor):
    """
    Writes its output into ``output_dir/<run_id>/`` with the manifest there,
    and ingests the manifest of the run folder whose name sorts last, as
    Chromium Cache and Firefox Cache do.
    """

    ingestion_tables = ("urls",)

    def __init__(self, output_dir: Path, *, status: str = "ok", existing=None, record_count=None):
        self._output_dir = output_dir
        self.status = status
        # has_existing_output(): None = as the extractor does it; a bool or
        # an exception = that answer
        self.existing = existing
        self.record_count = record_count
        self.extracted = 0
        self.ingested = 0
        self.ingested_manifests: list[Path] = []
        self.files_seen_at_start: list[str] = []

    @property
    def metadata(self) -> ExtractorMetadata:
        return ExtractorMetadata(
            name=NAME, display_name=DISPLAY, description="", category="browser",
            requires_tools=[], can_extract=True, can_ingest=True,
        )

    def can_run_extraction(self, evidence_fs):  # noqa: ARG002
        return True, ""

    def can_run_ingestion(self, output_dir):
        return self.has_existing_output(output_dir), "No manifest.json found"

    def get_config_widget(self, parent):  # noqa: ARG002
        return None

    def get_output_dir(self, case_root, evidence_label, config=None):  # noqa: ARG002
        return self._output_dir

    def has_existing_output(self, output_dir):
        if isinstance(self.existing, BaseException):
            raise self.existing
        if self.existing is not None:
            return self.existing
        return any(output_dir.glob("*/manifest.json"))

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.extracted += 1
        self.files_seen_at_start = sorted(p.name for p in output_dir.iterdir())
        write_run(output_dir, config["run_id"], self.status, record_count=self.record_count)
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        self.ingested += 1
        manifest_path = sorted(output_dir.glob("*/manifest.json"))[-1]
        self.ingested_manifests.append(manifest_path)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for url in manifest["urls"]:
            evidence_conn.execute(
                "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, ?, ?, ?)",
                (evidence_id, url, NAME, manifest["run_id"]),
            )
        return {"urls": len(manifest["urls"])}


def write_run(output_dir: Path, run_id: str, status, *, record_count=None, files=1) -> Path:
    """One run folder: a copied file and the manifest of the run."""
    run_dir = output_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "copied.bin").write_bytes(b"copied by " + run_id.encode())
    manifest = {
        "run_id": run_id,
        "files": [{"extracted_path": f"{run_id}/copied.bin"}] * files,
        "urls": URLS,
    }
    if status is not None:
        manifest["status"] = status
    if record_count is not None:
        manifest["record_count"] = record_count
    path = run_dir / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path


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
def collector(case_context):
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=case_context.manager)
    yield collector
    StatisticsCollector.reset()


def make_worker(case_context, workspace, extractor, evidence_logger=None):
    worker = ExtractAndIngestWorker(
        extractors=[extractor],
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=workspace,
        db_manager=case_context.manager,
        evidence_logger=evidence_logger,
    )
    log: list[str] = []
    finished: list[tuple] = []
    worker.log_message.connect(log.append)
    worker.batch_finished.connect(lambda *args: finished.append(args))
    return worker, log, finished


def evidence_log_lines(evidence_logger) -> list[str]:
    for handler in evidence_logger._logger.logger.handlers:
        handler.flush()
    return evidence_logger.log_path.read_text(encoding="utf-8").splitlines()


def urls_of(case_context) -> list[tuple]:
    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        return [tuple(row) for row in conn.execute(
            "SELECT url, run_id FROM urls WHERE discovered_by = ? ORDER BY url", (NAME,)
        )]
    finally:
        conn.close()


def extract(case_context, tmp_path, extractor, evidence_logger=None):
    """``_run_single_extraction`` as Run All calls it; returns the result and the run log."""
    worker, log, _ = make_worker(case_context, tmp_path, extractor, evidence_logger)
    result = worker._run_single_extraction(extractor, "evid", "20261203_090000")
    return result, log


def not_reused_lines(lines: list[str]) -> list[str]:
    return [line for line in lines if "Output of the last run was not reused" in line]


# ---------------------------------------------------------------------------
# The acceptance tests of the issue
# ---------------------------------------------------------------------------

def test_second_run_all_reuses_the_run_folder_and_ingests_it(case_context, tmp_path):
    output_dir = tmp_path / "output"
    extractor = _RunFolderExtractor(output_dir)

    # First Run All: extracts into a run folder and ingests it
    worker, _, finished = make_worker(case_context, tmp_path, extractor)
    worker.run()
    assert (extractor.extracted, extractor.ingested) == (1, 1)
    [run_folder] = [p for p in output_dir.iterdir() if p.is_dir()]
    copied = (run_folder / "copied.bin").read_bytes()
    assert finished[0][0] == [DISPLAY]

    # Second Run All: the output is reused, not extracted again, and ingested
    worker, log, finished = make_worker(case_context, tmp_path, extractor)
    worker.run()

    assert extractor.extracted == 1
    assert extractor.ingested == 2
    assert extractor.ingested_manifests[-1] == run_folder / "manifest.json"
    assert (run_folder / "copied.bin").read_bytes() == copied
    assert urls_of(case_context) == [(url, run_folder.name) for url in URLS]
    assert finished[0][0] == [DISPLAY]
    assert not_reused_lines(log) == []


@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_run_folder_of_an_error_or_cancelled_run_is_not_reused(
    case_context, tmp_path, evidence_logger, status
):
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, status)
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    # The new run starts in an empty folder: no file of the earlier run remains
    assert extractor.files_seen_at_start == []
    assert not (output_dir / OLDER).exists()
    expected = (
        f"Output of the last run was not reused (status: {status}, run_id: {OLDER}, 1 file); "
        "the output folder was deleted with everything in it, to extract again"
    )
    assert f"[{NAME}] {expected}" in log
    assert any(expected in line and "WARNING" in line for line in evidence_log_lines(evidence_logger))


@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_older_complete_run_folder_beside_a_newer_error_run_is_not_reused(case_context, tmp_path, status):
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "ok")
    write_run(output_dir, NEWER, status)
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert extractor.files_seen_at_start == []
    assert any(f"(status: {status}, run_id: {NEWER}, 1 file)" in line for line in log), log


# ---------------------------------------------------------------------------
# One test per reason of a deletion
# ---------------------------------------------------------------------------

def assert_deleted_with(log, evidence_logger, reason: str, level: str = "WARNING") -> None:
    """The deletion is one line of the run log and of the evidence log."""
    expected = (
        f"Output of the last run was not reused ({reason}); "
        "the output folder was deleted with everything in it, to extract again"
    )
    assert not_reused_lines(log) == [f"[{NAME}] {expected}"], log
    lines = not_reused_lines(evidence_log_lines(evidence_logger))
    assert len(lines) == 1, lines
    assert expected in lines[0] and level in lines[0], lines


def test_run_folder_without_manifest_is_deleted_with_its_reason(case_context, tmp_path, evidence_logger):
    """A run that did not end (killed) left a run folder without manifest.json."""
    output_dir = tmp_path / "output"
    (output_dir / OLDER).mkdir(parents=True)
    (output_dir / OLDER / "copied.bin").write_bytes(b"part")
    (output_dir / OLDER / "manifest.partial.json").write_text(json.dumps({"status": "in_progress"}))
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert extractor.files_seen_at_start == []
    assert_deleted_with(log, evidence_logger, "no manifest.json of a run was found")


def test_newer_run_folder_without_manifest_beside_a_complete_one_is_not_reused(
    case_context, tmp_path, evidence_logger
):
    """The older run is complete, but the last run did not write a manifest."""
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "ok")
    (output_dir / NEWER).mkdir()
    (output_dir / NEWER / "copied.bin").write_bytes(b"part")
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert extractor.files_seen_at_start == []
    assert_deleted_with(
        log, evidence_logger, f"the folder named by a run id that sorts last, {NEWER}, has no manifest.json"
    )


def test_extractor_that_reports_no_output_is_deleted_with_its_reason(case_context, tmp_path, evidence_logger):
    """For example File List: its has_existing_output() is always False."""
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "manifest.json").write_text(json.dumps({"run_id": "r", "status": "ok"}))
    extractor = _RunFolderExtractor(output_dir, existing=False)

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert_deleted_with(
        log, evidence_logger, "the extractor reports no output it can reuse", level="INFO"
    )


def test_failed_check_is_not_taken_for_no_output(case_context, tmp_path, evidence_logger):
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "ok")
    extractor = _RunFolderExtractor(output_dir, existing=OSError("disk\nunreadable"))

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert extractor.files_seen_at_start == []
    assert_deleted_with(
        log, evidence_logger, "the check of the output failed: OSError: disk unreadable"
    )


def test_manifest_in_the_output_folder_and_in_a_run_folder_is_not_reused(
    case_context, tmp_path, evidence_logger
):
    """Which of the two is the last run's is not known: the check does not guess."""
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "ok")
    (output_dir / "manifest.json").write_text(json.dumps({"run_id": "top", "status": "ok"}))
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert_deleted_with(
        log, evidence_logger,
        f"more than one manifest.json may be the last run's: manifest.json and {OLDER}/manifest.json",
    )


def test_manifest_in_a_later_subfolder_is_not_reused(case_context, tmp_path, evidence_logger):
    """The ingestion takes the manifest whose folder sorts last; the check looked at another."""
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "ok")
    write_run(output_dir, "zz_other", "ok")
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert_deleted_with(
        log, evidence_logger,
        f"more than one manifest.json may be the last run's: {OLDER}/manifest.json and zz_other/manifest.json",
    )


def test_empty_output_folder_is_deleted_without_a_line(case_context, tmp_path, evidence_logger):
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert extractor.extracted == 1
    assert not_reused_lines(log) == []
    assert not_reused_lines(evidence_log_lines(evidence_logger)) == []


def test_run_folder_name_with_line_break_is_one_line(case_context, tmp_path):
    """A folder name is written to the log on one line."""
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "ok")
    (output_dir / (NEWER + "\nfake")).mkdir()
    extractor = _RunFolderExtractor(output_dir)

    _, log = extract(case_context, tmp_path, extractor)

    assert any(f"the folder named by a run id that sorts last, {NEWER} fake, has no manifest.json" in line for line in log), log


# ---------------------------------------------------------------------------
# Reused output of a run folder: several runs, statistics, record count
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("status", ["ok", "partial", "skipped", None])
def test_last_of_several_complete_run_folders_is_reused(case_context, tmp_path, status):
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "ok")
    write_run(output_dir, NEWER, status)
    extractor = _RunFolderExtractor(output_dir)

    result, log = extract(case_context, tmp_path, extractor)

    assert result == (True, "")
    assert extractor.extracted == 0
    assert (output_dir / OLDER / "copied.bin").exists() and (output_dir / NEWER / "copied.bin").exists()
    assert not_reused_lines(log) == []


def test_reused_partial_run_folder_keeps_partial_and_its_record_count(
    case_context, tmp_path, evidence_logger, collector
):
    output_dir = tmp_path / "output"
    write_run(output_dir, OLDER, "partial", record_count=7, files=3)
    extractor = _RunFolderExtractor(output_dir)

    worker, log, finished = make_worker(case_context, tmp_path, extractor, evidence_logger)
    worker.run()

    assert extractor.extracted == 0
    assert extractor.ingested == 1
    succeeded, partial, skipped, failed, cancelled, _ = finished[0]
    assert (succeeded, partial, skipped, failed, cancelled) == ([], [DISPLAY], [], [], False)
    row = get_extractor_statistics_by_name(
        case_context.manager, case_context.evidence_id, case_context.evidence_label, NAME
    )
    assert row["extraction_status"] == "partial"
    assert row["status"] == "partial"
    assert json.loads(row["discovered"]) == {"files": 3}

    conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
    try:
        records = conn.execute(
            "SELECT records_extracted FROM process_log WHERE extractor_name = ? ORDER BY id LIMIT 1",
            (NAME,),
        ).fetchone()[0]
    finally:
        conn.close()
    # The count of the extraction is what the run reported to the
    # statistics (#168), not the record_count of the manifest
    assert records == 3


# ---------------------------------------------------------------------------
# The real extractors with run folders
# ---------------------------------------------------------------------------

# (extractor, name of a run folder as the extractor names it)
REAL_RUN_FOLDER_EXTRACTORS = [
    ("cache_simple", "20261201T090000_ab12cd34"),      # Chromium Cache
    ("cache_firefox", "20261201_090000"),              # Firefox Cache (run id of Run All)
    ("safari_cache", "20261201T090000_ab12cd34"),
    ("safari_top_sites", "20261201T090000_ab12cd34"),
    ("safari_extensions", "20261201T090000_ab12cd34"),
    ("safari_favicons", "20261201T090000_ab12cd34"),
    ("safari_reading_list", "20261201T090000_ab12cd34"),
]


def real_extractor(extractor_registry, monkeypatch, name):
    """The registered extractor; its extraction only counts that it ran."""
    extractor = extractor_registry.get(name)
    runs: list[int] = []

    def run_extraction(*args, **kwargs):  # noqa: ARG001
        runs.append(1)
        return True

    monkeypatch.setattr(extractor, "run_extraction", run_extraction)
    monkeypatch.setattr(extractor, "can_run_extraction", lambda *args, **kwargs: (True, ""))
    return extractor, runs


def real_output_dir(extractor, case_context, workspace: Path) -> Path:
    return extractor.get_output_dir(
        workspace, slugify_label(case_context.evidence_label, case_context.evidence_id)
    )


def real_extract(case_context, workspace, extractor, evidence_logger=None):
    worker, log, _ = make_worker(case_context, workspace, extractor, evidence_logger)
    slug = slugify_label(case_context.evidence_label, case_context.evidence_id)
    return worker._run_single_extraction(extractor, slug, "20261203_090000"), log


@pytest.mark.parametrize("name, run_folder", REAL_RUN_FOLDER_EXTRACTORS)
def test_real_extractor_with_run_folder_is_reused(
    case_context, extractor_registry, monkeypatch, tmp_path, name, run_folder
):
    extractor, runs = real_extractor(extractor_registry, monkeypatch, name)
    output_dir = real_output_dir(extractor, case_context, tmp_path)
    write_run(output_dir, run_folder, "ok")

    result, log = real_extract(case_context, tmp_path, extractor)

    assert result == (True, "")
    assert runs == []
    assert (output_dir / run_folder / "copied.bin").exists()
    assert not_reused_lines(log) == []


@pytest.mark.parametrize("status", ["error", "cancelled"])
@pytest.mark.parametrize("name, run_folder", REAL_RUN_FOLDER_EXTRACTORS)
def test_real_extractor_with_error_or_cancelled_run_folder_is_extracted_again(
    case_context, extractor_registry, monkeypatch, tmp_path, evidence_logger, name, run_folder, status
):
    extractor, runs = real_extractor(extractor_registry, monkeypatch, name)
    output_dir = real_output_dir(extractor, case_context, tmp_path)
    write_run(output_dir, run_folder, status)

    result, log = real_extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert runs == [1]
    assert not (output_dir / run_folder).exists()
    expected = f"Output of the last run was not reused (status: {status}, run_id: {run_folder}, 1 file)"
    assert any(expected in line for line in log), log
    assert any(expected in line for line in evidence_log_lines(evidence_logger))


def test_real_chromium_cache_with_an_interrupted_newer_run_is_not_reused(
    case_context, extractor_registry, monkeypatch, tmp_path
):
    """A newer run that left only manifest.partial.json is the last run, not the older one."""
    extractor, runs = real_extractor(extractor_registry, monkeypatch, "cache_simple")
    output_dir = real_output_dir(extractor, case_context, tmp_path)
    write_run(output_dir, OLDER, "ok")
    (output_dir / NEWER).mkdir()
    (output_dir / NEWER / "manifest.partial.json").write_text(json.dumps({"status": "in_progress"}))

    result, log = real_extract(case_context, tmp_path, extractor)

    assert result == (True, "")
    assert runs == [1]
    assert any(f"the folder named by a run id that sorts last, {NEWER}, has no manifest.json" in line for line in log), log


def test_real_safari_extractor_with_manifest_in_the_output_folder_is_reused_as_before(
    case_context, extractor_registry, monkeypatch, tmp_path
):
    """Safari History writes its manifest beside the run folder of its files."""
    extractor, runs = real_extractor(extractor_registry, monkeypatch, "safari_history")
    output_dir = real_output_dir(extractor, case_context, tmp_path)
    (output_dir / OLDER).mkdir(parents=True)
    (output_dir / OLDER / "History.db").write_bytes(b"db")
    (output_dir / "manifest.json").write_text(json.dumps({"run_id": OLDER, "status": "ok", "files": []}))

    result, log = real_extract(case_context, tmp_path, extractor)

    assert result == (True, "")
    assert runs == []
    assert not_reused_lines(log) == []


def test_swiftbeaver_without_manifest_is_extracted_again_with_a_line(
    case_context, extractor_registry, monkeypatch, tmp_path
):
    """SwiftBeaver writes no manifest.json: its output is not reused, as before."""
    extractor, runs = real_extractor(extractor_registry, monkeypatch, "swiftbeaver")
    output_dir = real_output_dir(extractor, case_context, tmp_path)
    (output_dir / "20261201_090000_run" / "metadata").mkdir(parents=True)
    (output_dir / "20261201_090000_run" / "metadata" / "carved_files.jsonl").write_text("")
    assert extractor.has_existing_output(output_dir)

    result, log = real_extract(case_context, tmp_path, extractor)

    assert result == (True, "")
    assert runs == [1]
    assert not_reused_lines(log) == [
        "[swiftbeaver] Output of the last run was not reused (no manifest.json of a run was found); "
        "the output folder was deleted with everything in it, to extract again"
    ]


# ---------------------------------------------------------------------------
# A manifest.json of the last run that cannot be read or is not a JSON object
# (issue #214)
# ---------------------------------------------------------------------------

# The damaged manifests of the issue, and the start of the reason they give
DAMAGED_MANIFESTS = {
    "empty": (
        b"",
        "the manifest.json of the last run could not be read: {name}, "
        "JSONDecodeError: Expecting value: line 1 column 1 (char 0)",
    ),
    "cut off": (
        b'{"run_id": "r", "status": "ok", "fi',
        "the manifest.json of the last run could not be read: {name}, "
        "JSONDecodeError: Unterminated string starting at: line 1 column 33 (char 32)",
    ),
    "not an object": (
        b"[]",
        "the manifest.json of the last run is not a JSON object: {name} holds a JSON array",
    ),
}

# Where the manifest of the last run is: at the top of the output folder
# (most extractors) or in a run folder
MANIFEST_LAYOUTS = {"output folder": "", "run folder": OLDER}


class _TopLevelExtractor(_RunFolderExtractor):
    """Writes ``output_dir/manifest.json`` beside a copied file, as most extractors do."""

    def has_existing_output(self, output_dir):
        return (output_dir / "manifest.json").exists()

    def run_extraction(self, evidence_fs, output_dir, config, callbacks):  # noqa: ARG002
        self.extracted += 1
        self.files_seen_at_start = sorted(p.name for p in output_dir.iterdir())
        (output_dir / "copied.bin").write_bytes(b"copied by " + config["run_id"].encode())
        manifest = {"run_id": config["run_id"], "status": self.status, "urls": URLS}
        (output_dir / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        return True

    def run_ingestion(self, output_dir, evidence_conn, evidence_id, config, callbacks):  # noqa: ARG002
        self.ingested += 1
        manifest_path = output_dir / "manifest.json"
        self.ingested_manifests.append(manifest_path)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for url in manifest["urls"]:
            evidence_conn.execute(
                "INSERT INTO urls (evidence_id, url, discovered_by, run_id) VALUES (?, ?, ?, ?)",
                (evidence_id, url, NAME, manifest["run_id"]),
            )
        return {"urls": len(manifest["urls"])}


def _damaged_output(output_dir: Path, folder: str, content: bytes) -> Path:
    """Output of an earlier run whose manifest.json holds ``content``."""
    directory = output_dir / folder if folder else output_dir
    directory.mkdir(parents=True)
    (directory / "copied.bin").write_bytes(b"copied by the earlier run")
    path = directory / "manifest.json"
    path.write_bytes(content)
    return path


@pytest.mark.parametrize("folder", MANIFEST_LAYOUTS.values(), ids=MANIFEST_LAYOUTS.keys())
@pytest.mark.parametrize("kind", DAMAGED_MANIFESTS)
def test_run_all_extracts_again_when_the_manifest_cannot_be_read(
    case_context, tmp_path, evidence_logger, kind, folder
):
    content, reason = DAMAGED_MANIFESTS[kind]
    output_dir = tmp_path / "output"
    _damaged_output(output_dir, folder, content)
    extractor = (_RunFolderExtractor if folder else _TopLevelExtractor)(output_dir)
    # The extractor reports the output: before #214 it was reused
    assert extractor.has_existing_output(output_dir)

    worker, log, finished = make_worker(case_context, tmp_path, extractor, evidence_logger)
    worker.run()

    assert extractor.extracted == 1
    # The new run starts in an empty folder: no file of the earlier run remains
    assert extractor.files_seen_at_start == []
    assert extractor.ingested == 1
    assert finished[0][0] == [DISPLAY]
    name = f"{folder}/manifest.json" if folder else "manifest.json"
    assert_deleted_with(log, evidence_logger, reason.format(name=name))
    # What was ingested is the output of the new run
    # The rows carry the run id of the new extraction (#168)
    assert urls_of(case_context) == [(url, worker._extraction_run_ids[NAME]) for url in URLS]


@pytest.mark.parametrize("folder", MANIFEST_LAYOUTS.values(), ids=MANIFEST_LAYOUTS.keys())
def test_run_all_reuses_a_readable_manifest_without_a_status(case_context, tmp_path, folder):
    """Only a manifest that cannot be read or is not an object is a reason (#214)."""
    output_dir = tmp_path / "output"
    path = _damaged_output(output_dir, folder, b"")
    path.write_text(json.dumps({"run_id": "earlier", "urls": URLS}), encoding="utf-8")
    extractor = (_RunFolderExtractor if folder else _TopLevelExtractor)(output_dir)

    worker, log, finished = make_worker(case_context, tmp_path, extractor)
    worker.run()

    assert extractor.extracted == 0
    assert extractor.ingested == 1
    assert (path.parent / "copied.bin").read_bytes() == b"copied by the earlier run"
    assert finished[0][0] == [DISPLAY]
    assert not_reused_lines(log) == []


@pytest.mark.parametrize("kind", DAMAGED_MANIFESTS)
@pytest.mark.parametrize("name, run_folder", REAL_RUN_FOLDER_EXTRACTORS)
def test_real_extractor_with_a_damaged_run_folder_manifest_is_extracted_again(
    case_context, extractor_registry, monkeypatch, tmp_path, evidence_logger, name, run_folder, kind
):
    content, reason = DAMAGED_MANIFESTS[kind]
    extractor, runs = real_extractor(extractor_registry, monkeypatch, name)
    output_dir = real_output_dir(extractor, case_context, tmp_path)
    _damaged_output(output_dir, run_folder, content)

    result, log = real_extract(case_context, tmp_path, extractor, evidence_logger)

    assert result == (True, "")
    assert runs == [1]
    assert not (output_dir / run_folder).exists()
    expected = f"Output of the last run was not reused ({reason.format(name=f'{run_folder}/manifest.json')})"
    assert any(expected in line for line in log), log
    assert any(expected in line for line in evidence_log_lines(evidence_logger))


# Extractors that write no manifest.json of their own (as in
# tests/extractors/_shared/test_output_reuse.py)
NO_MANIFEST_OUTPUT = {"file_list", "bulk_extractor", "swiftbeaver"}
RUN_FOLDERS = dict(REAL_RUN_FOLDER_EXTRACTORS)


def _registered_names():
    from tests.conftest import _build_extractor_registry

    return sorted(e.metadata.name for e in _build_extractor_registry().get_all())


@pytest.mark.parametrize("name", [n for n in _registered_names() if n not in NO_MANIFEST_OUTPUT])
def test_every_real_extractor_with_an_empty_manifest_is_extracted_again(
    case_context, extractor_registry, monkeypatch, tmp_path, name
):
    """For every extractor, with the manifest where the extractor writes it (#214)."""
    extractor, runs = real_extractor(extractor_registry, monkeypatch, name)
    output_dir = real_output_dir(extractor, case_context, tmp_path)
    folder = RUN_FOLDERS.get(name, "")
    _damaged_output(output_dir, folder, b"")

    result, log = real_extract(case_context, tmp_path, extractor)

    assert result == (True, "")
    assert runs == [1]
    manifest = f"{folder}/manifest.json" if folder else "manifest.json"
    assert not_reused_lines(log) == [
        f"[{name}] Output of the last run was not reused (the manifest.json of the last run "
        f"could not be read: {manifest}, JSONDecodeError: Expecting value: line 1 column 1 (char 0)); "
        "the output folder was deleted with everything in it, to extract again"
    ]


# The can_run_ingestion methods that used a manifest that is not a JSON object
# as a dict and raised (#214), with a run folder as the extractor names it
GUARDED_INGESTION_CHECKS = [
    (name, run_folder) for name, run_folder in REAL_RUN_FOLDER_EXTRACTORS if name != "cache_simple"
]


@pytest.mark.parametrize("name, run_folder", GUARDED_INGESTION_CHECKS)
def test_run_all_with_a_manifest_that_is_not_an_object_runs_the_other_ingestions(
    case_context, extractor_registry, monkeypatch, tmp_path, name, run_folder
):
    """The extractor's ingestion is skipped with a reason; the batch goes on and ends."""
    damaged = extractor_registry.get(name)

    def run_extraction(output_dir, **kwargs):  # noqa: ARG001
        # A run that leaves a manifest.json that is JSON but not an object
        (output_dir / run_folder).mkdir(parents=True)
        (output_dir / run_folder / "manifest.json").write_text("[]")
        return True

    monkeypatch.setattr(damaged, "run_extraction", run_extraction)
    monkeypatch.setattr(damaged, "can_run_extraction", lambda *args, **kwargs: (True, ""))
    other = _TopLevelExtractor(tmp_path / "other_output")

    worker = ExtractAndIngestWorker(
        extractors=[damaged, other],
        evidence_fs=None,
        evidence_source_path=None,
        evidence_id=case_context.evidence_id,
        evidence_label=case_context.evidence_label,
        workspace_dir=tmp_path,
        db_manager=case_context.manager,
    )
    log: list[str] = []
    finished: list[tuple] = []
    worker.log_message.connect(log.append)
    worker.batch_finished.connect(lambda *args: finished.append(args))

    worker.run()

    assert len(finished) == 1
    succeeded, partial, skipped, failed, cancelled, _ = finished[0]
    assert (succeeded, partial, failed, cancelled) == ([DISPLAY], [], [], False)
    display = damaged.metadata.display_name
    assert [entry[0] for entry in skipped] == [display]
    assert f"{run_folder}/manifest.json is not a JSON object" in skipped[0][1]
    assert other.ingested == 1
    # The rows carry the run id of the new extraction (#168)
    assert urls_of(case_context) == [(url, worker._extraction_run_ids[NAME]) for url in URLS]
