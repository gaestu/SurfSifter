"""File List: an exception in the generation ends the run with an error (issue #229).

The extractor caught only a cancel (``InterruptedError``) around the
generator, for an image and for a folder. Any other exception left
``run_extraction``: no ``manifest.json`` of the run, the statistics run left
``running``, and a connection the extractor had opened itself not closed. It
is the fault of #153, left in this one extractor.

Such a run now ends as a failed generation ends:

- the rows written before the exception stay in the file list;
- ``manifest.json`` with status ``error``, the type and the text of the
  exception, and a note that says what is not known; the generator handed
  over no record of the run, so the manifest has no partition records, no
  counts and nothing of what a folder walk left out (no ``0`` and no ``[]``
  presented as a result);
- the error is reported through ``on_error``; the statistics run ends with
  ``failed``, the value of a returned failure;
- a connection the extractor opened is closed; ``run_extraction`` returns
  ``False``;
- the traceback is in the application log (``exc_info``), not in a message;
- as in ``abort_extraction`` (#153), the error is reported, the statistics
  end and the connection is closed also when the manifest cannot be
  written; the error of that write passes on to the worker.

What reads the manifest shows such a run as failed: the texts of the status
row, the status of the last run that decides reuse and ingestion
(``output_reuse``), and the status of the process_log row of the run.

A cancel ends as before, for an image and for a folder.

The generators are the real ones: for an image with a stand-in for ``fls``
(``tests.fixtures.fake_fls``) and a replaced partition detection, for a
folder on a folder of the test. Their ``generate`` raises after it has
written its rows.
"""
from __future__ import annotations

import json
import logging
import sqlite3
import sys
from pathlib import Path

import pytest

import extractors.system.file_list.extractor as extractor_module
import extractors.system.file_list.folder_generator as folder_module
import extractors.system.file_list.sleuthkit_generator as generator_module
from core.evidence_fs import MountedFS, PyEwfTskFS
from core.statistics_collector import StatisticsCollector
from extractors._shared.log_text import log_safe
from extractors._shared.output_reuse import has_reusable_output, unusable_run_status
from extractors.system.file_list import SystemFileListExtractor
from extractors.system.file_list.extractor import GENERATION_EXCEPTION_NOTE
from extractors.system.file_list.run_status import (
    FOLDER_SOURCE,
    coverage_text,
    last_run_text,
    left_out_text,
)
from extractors.workers import extraction_status
from tests.fixtures.fake_fls import FakeFls, partition

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the fake fls is a shell script")

EWF_PATHS = [Path("/evidence/image.E01")]
EFI, WINDOWS = 2048, 239616

# The text of the exception can hold a path of the evidence; it is kept as it is
ERROR_TEXT = "index of /Users/a\u202eb/History could not be built"
REASON = f"RuntimeError: {ERROR_TEXT}"

# What a manifest after an exception must not claim: the generator handed
# over no record of the run
UNKNOWN_KEYS = (
    "partitions", "partition_stats", "partitions_processed", "fls_errors",
    "incomplete_partitions", "record_count", "total_files", "entries",
    "files_seen", "already_listed", "left_out", "incomplete_kinds",
)

# Keys of manifest.json of a cancelled run, as before #229
IMAGE_MANIFEST_KEYS = {
    "source", "run_id", "status", "error", "record_count", "total_files",
    "partitions_processed", "duration_seconds", "partition_stats", "fls_errors",
    "incomplete_partitions", "tools", "fls_calls", "partition_detection",
    "partitions", "notes",
}
FOLDER_MANIFEST_KEYS = {
    "source", "run_id", "status", "error", "record_count", "total_files", "entries",
    "files_seen", "already_listed", "duration_seconds", "accessed_time_reason",
    "folder", "folder_resolved", "folder_resolved_when_added", "folder_differs_from_added",
    "file_times", "accessed_time", "links_followed", "left_out", "incomplete_kinds",
}


class RecordingCallbacks:
    """Extractor callbacks that keep the errors and the run log; can cancel."""

    def __init__(self, cancel_at_step: str | None = None) -> None:
        self.errors: list[tuple[str, str]] = []
        self.logs: list[tuple[str, str]] = []
        self.steps: list[str] = []
        self._cancel_at_step = cancel_at_step

    def on_step(self, step_name):
        self.steps.append(step_name)

    def on_progress(self, current, total, message=""):  # noqa: ARG002
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error, details=""):
        self.errors.append((error, details))

    def is_cancelled(self):
        return self._cancel_at_step is not None and any(
            step.startswith(self._cancel_at_step) for step in self.steps
        )

    def warnings(self) -> list[str]:
        return [message for level, message in self.logs if level == "warning"]


class OpeningManager:
    """Stands for the case's DatabaseManager: opens a new connection each time."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.opened: list[sqlite3.Connection] = []

    def get_evidence_conn(self, evidence_id, evidence_label):  # noqa: ARG002
        conn = sqlite3.connect(self.path)
        self.opened.append(conn)
        return conn


def is_closed(conn: sqlite3.Connection) -> bool:
    try:
        conn.execute("SELECT 1")
    except sqlite3.ProgrammingError:
        return True
    return False


def fake_ewf_fs() -> PyEwfTskFS:
    """EWF evidence that passes isinstance() without opening an image."""
    fs = object.__new__(PyEwfTskFS)
    fs.ewf_paths = list(EWF_PATHS)
    return fs


def file_paths(conn) -> list[str]:
    return [row[0] for row in conn.execute("SELECT file_path FROM file_list ORDER BY file_path")]


@pytest.fixture
def collector():
    """The statistics collector of the application, without a database."""
    StatisticsCollector.reset()
    collector = StatisticsCollector.install(db_manager=None)
    yield collector
    StatisticsCollector.reset()


@pytest.fixture
def fake_fls(tmp_path, monkeypatch) -> FakeFls:
    """fls for the extractor and the generator; two partitions with entries."""
    fls = FakeFls(tmp_path / "sleuthkit")
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: str(fls.path))
    monkeypatch.setattr(generator_module, "get_sleuthkit_bin", lambda name: str(fls.path))
    monkeypatch.setattr(
        generator_module, "list_ewf_partitions",
        lambda ewf_paths: [partition(1, EFI, "EFI system partition"), partition(2, WINDOWS)],
    )
    fls.set_listing(EFI, allocated=["/EFI/Boot/bootx64.efi"])
    fls.set_listing(WINDOWS, allocated=["/Users/a/History", "/Users/a/Cookies"])
    return fls


@pytest.fixture
def raising_image_generator(monkeypatch):
    """The fls generator, whose generate() raises after it has written its rows."""

    class RaisingGenerator(generator_module.SleuthKitFileListGenerator):
        def generate(self, progress_callback=None, log_callback=None):
            super().generate(progress_callback=progress_callback, log_callback=log_callback)
            raise RuntimeError(ERROR_TEXT)

    monkeypatch.setattr(generator_module, "SleuthKitFileListGenerator", RaisingGenerator)


@pytest.fixture
def folder_fs(tmp_path) -> MountedFS:
    root = tmp_path / "folder evidence"
    for rel_path in ("Users/a/History", "Users/a/Cookies", "readme.txt"):
        path = root / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")
    return MountedFS(root)


@pytest.fixture
def raising_folder_generator(monkeypatch):
    """The folder walk, whose generate() raises after it has written its rows."""

    class RaisingGenerator(folder_module.FolderFileListGenerator):
        def generate(self, progress_callback=None, log_callback=None):
            super().generate(progress_callback=progress_callback, log_callback=log_callback)
            raise RuntimeError(ERROR_TEXT)

    monkeypatch.setattr(folder_module, "FolderFileListGenerator", RaisingGenerator)


def config_with(case_context, evidence_db=None, db_manager=None) -> dict:
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
    }
    if evidence_db is not None:
        config["evidence_conn"] = evidence_db
    if db_manager is not None:
        config["db_manager"] = db_manager
    return config


def read_manifest(output_dir: Path) -> dict:
    return json.loads((output_dir / "manifest.json").read_text(encoding="utf-8"))


def assert_ended_with_error(returned, callbacks, collector, case_context, output_dir, caplog) -> dict:
    """The checks of every run that ended on the exception; returns the manifest."""
    assert returned is False
    assert callbacks.errors == [("Generation failed", REASON)]

    manifest = read_manifest(output_dir)
    assert manifest["status"] == "error"
    assert manifest["error"] == REASON
    assert manifest["notes"] == [GENERATION_EXCEPTION_NOTE]
    assert manifest["run_id"] != "earlier"
    for key in UNKNOWN_KEYS:
        assert key not in manifest, f"{key} is not known after the exception"

    # The statistics run ended as a failed generation ends
    statistics = collector.get_stats(case_context.evidence_id, "file_list")
    assert statistics.status == "failed"
    assert statistics.finished_at is not None

    # The traceback is in the application log, not in a message
    records = [record for record in caplog.records if REASON in record.getMessage()]
    assert len(records) == 1
    assert isinstance(records[0].exc_info[1], RuntimeError)
    assert "Traceback" not in records[0].getMessage()
    return manifest


def earlier_manifest(output_dir: Path, source: str) -> None:
    """manifest.json of an earlier good run: the failed run must replace it."""
    output_dir.mkdir(parents=True)
    (output_dir / "manifest.json").write_text(
        json.dumps({"source": source, "status": "ok", "run_id": "earlier"})
    )


# ---------------------------------------------------------------------------
# An image
# ---------------------------------------------------------------------------

def test_image_generation_that_raises_ends_with_error(
    case_context, evidence_db, collector, fake_fls, raising_image_generator, tmp_path, caplog,
):
    output_dir = tmp_path / "file_list"
    earlier_manifest(output_dir, "fls_generation")
    callbacks = RecordingCallbacks()

    with caplog.at_level(logging.ERROR):
        returned = SystemFileListExtractor().run_extraction(
            fake_ewf_fs(), output_dir, config_with(case_context, evidence_db), callbacks
        )

    manifest = assert_ended_with_error(returned, callbacks, collector, case_context, output_dir, caplog)
    assert manifest["source"] == "fls_generation"
    # The rows written before the exception stay; nothing is left open on
    # the connection of the application
    assert file_paths(evidence_db) == ["/EFI/Boot/bootx64.efi", "/Users/a/Cookies", "/Users/a/History"]
    assert evidence_db.in_transaction is False
    assert not is_closed(evidence_db)


def test_image_generation_that_raises_closes_the_connection_the_extractor_opened(
    case_context, evidence_db, collector, fake_fls, raising_image_generator, tmp_path, caplog,
):
    manager = OpeningManager(
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    )
    output_dir = tmp_path / "file_list"
    callbacks = RecordingCallbacks()

    with caplog.at_level(logging.ERROR):
        returned = SystemFileListExtractor().run_extraction(
            fake_ewf_fs(), output_dir, config_with(case_context, db_manager=manager), callbacks
        )

    assert_ended_with_error(returned, callbacks, collector, case_context, output_dir, caplog)
    [opened] = manager.opened
    assert is_closed(opened)
    assert file_paths(evidence_db) == ["/EFI/Boot/bootx64.efi", "/Users/a/Cookies", "/Users/a/History"]


def test_image_cancel_ends_as_before(case_context, evidence_db, collector, fake_fls, tmp_path, caplog):
    """Cancelled at the start of partition 2: the manifest, statistics and log lines of before."""
    output_dir = tmp_path / "file_list"
    callbacks = RecordingCallbacks(cancel_at_step="Partition 1:")

    with caplog.at_level(logging.ERROR):
        returned = SystemFileListExtractor().run_extraction(
            fake_ewf_fs(), output_dir, config_with(case_context, evidence_db), callbacks
        )

    assert returned is False
    assert callbacks.errors == []
    stopped = "the generation stopped before the partition was listed completely (cancelled by the user)"
    assert callbacks.warnings() == [
        "Generation cancelled by user",
        f"Partition 2 (Basic data partition) is not listed completely (0 entries): {stopped}",
    ]
    manifest = read_manifest(output_dir)
    assert set(manifest) == IMAGE_MANIFEST_KEYS
    assert manifest["status"] == "cancelled"
    assert manifest["error"] == "Generation cancelled by user"
    assert [part["completed"] for part in manifest["partitions"]] == [True, False]
    assert manifest["record_count"] == 1
    assert collector.get_stats(case_context.evidence_id, "file_list").status == "cancelled"
    assert file_paths(evidence_db) == ["/EFI/Boot/bootx64.efi"]
    # A cancel is no error of the program
    assert not [record for record in caplog.records if record.name.endswith("file_list.extractor")]


# ---------------------------------------------------------------------------
# A folder
# ---------------------------------------------------------------------------

def test_folder_walk_that_raises_ends_with_error(
    case_context, evidence_db, collector, folder_fs, raising_folder_generator, tmp_path, caplog,
):
    output_dir = tmp_path / "file_list"
    earlier_manifest(output_dir, FOLDER_SOURCE)
    callbacks = RecordingCallbacks()

    with caplog.at_level(logging.ERROR):
        returned = SystemFileListExtractor().run_extraction(
            folder_fs, output_dir, config_with(case_context, evidence_db), callbacks
        )

    manifest = assert_ended_with_error(returned, callbacks, collector, case_context, output_dir, caplog)
    # What the extractor knows without the generator: the folder, the times
    assert manifest["source"] == FOLDER_SOURCE
    assert manifest["folder"] == str(folder_fs.mount_point)
    assert manifest["file_times"] == "not_stored"
    assert manifest["accessed_time"] == "not_stored"
    assert manifest["links_followed"] is False
    assert file_paths(evidence_db) == ["/Users/a/Cookies", "/Users/a/History", "/readme.txt"]
    assert evidence_db.in_transaction is False
    assert not is_closed(evidence_db)


def test_folder_walk_that_raises_closes_the_connection_the_extractor_opened(
    case_context, evidence_db, collector, folder_fs, raising_folder_generator, tmp_path, caplog,
):
    manager = OpeningManager(
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    )
    output_dir = tmp_path / "file_list"
    callbacks = RecordingCallbacks()

    with caplog.at_level(logging.ERROR):
        returned = SystemFileListExtractor().run_extraction(
            folder_fs, output_dir, config_with(case_context, db_manager=manager), callbacks
        )

    assert_ended_with_error(returned, callbacks, collector, case_context, output_dir, caplog)
    [opened] = manager.opened
    assert is_closed(opened)
    assert file_paths(evidence_db) == ["/Users/a/Cookies", "/Users/a/History", "/readme.txt"]


def test_folder_cancel_ends_as_before(case_context, evidence_db, collector, folder_fs, tmp_path, caplog):
    """Cancelled at the first progress report of the walk."""
    output_dir = tmp_path / "file_list"
    callbacks = RecordingCallbacks(cancel_at_step="Generating file list from the folder")

    with caplog.at_level(logging.ERROR):
        returned = SystemFileListExtractor().run_extraction(
            folder_fs, output_dir, config_with(case_context, evidence_db), callbacks
        )

    assert returned is False
    assert callbacks.errors == []
    assert callbacks.warnings() == ["Generation cancelled by user"]
    manifest = read_manifest(output_dir)
    assert set(manifest) == FOLDER_MANIFEST_KEYS
    assert manifest["status"] == "cancelled"
    assert manifest["error"] == "Generation cancelled by user"
    assert manifest["entries"] == 0
    assert collector.get_stats(case_context.evidence_id, "file_list").status == "cancelled"
    assert file_paths(evidence_db) == []
    assert not [record for record in caplog.records if record.name.endswith("file_list.extractor")]


# ---------------------------------------------------------------------------
# What reads the manifest shows the run as failed
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("kind", ["image", "folder"])
def test_readers_show_the_run_as_failed(
    kind, case_context, evidence_db, collector, fake_fls, raising_image_generator, folder_fs,
    raising_folder_generator, tmp_path,
):
    output_dir = tmp_path / "file_list"
    evidence_fs = fake_ewf_fs() if kind == "image" else folder_fs
    returned = SystemFileListExtractor().run_extraction(
        evidence_fs, output_dir, config_with(case_context, evidence_db), RecordingCallbacks()
    )
    manifest = read_manifest(output_dir)

    # The status row: the outcome, and no partition or folder line taken
    # from what is not known
    assert last_run_text(manifest) == f"Last generation: failed - {log_safe(REASON, limit=300)}"
    assert coverage_text(manifest) is None
    assert left_out_text(manifest.get("left_out")) == ""
    # The last run ended with an error: not reused, not ingested, extracted
    # again by the next run
    assert unusable_run_status(output_dir) == "error"
    assert has_reusable_output(SystemFileListExtractor(), output_dir) is False
    # The status of the process_log row of the run
    assert extraction_status(returned, output_dir) == "error"


# ---------------------------------------------------------------------------
# The manifest cannot be written
# ---------------------------------------------------------------------------

@pytest.fixture
def unwritable_manifest(monkeypatch):
    """The write of the manifest after the exception fails, as in a folder without write access."""
    denied = PermissionError(13, "Permission denied")

    def refuse(self, output_dir, *args, **kwargs):  # noqa: ARG001
        raise denied

    monkeypatch.setattr(SystemFileListExtractor, "_write_exception_manifest", refuse)
    return denied


@pytest.mark.parametrize("kind", ["image", "folder"])
def test_generation_that_raises_ends_also_when_the_manifest_cannot_be_written(
    kind, case_context, evidence_db, collector, fake_fls, raising_image_generator, folder_fs,
    raising_folder_generator, unwritable_manifest, tmp_path,
):
    """As abort_extraction (#153): the error is reported first, the statistics
    end and the connection the extractor opened is closed; the error of the
    write passes on to the worker."""
    manager = OpeningManager(
        case_context.manager.evidence_db_path(case_context.evidence_id, case_context.evidence_label)
    )
    evidence_fs = fake_ewf_fs() if kind == "image" else folder_fs
    callbacks = RecordingCallbacks()

    with pytest.raises(PermissionError) as raised:
        SystemFileListExtractor().run_extraction(
            evidence_fs, tmp_path / "file_list", config_with(case_context, db_manager=manager),
            callbacks,
        )

    assert raised.value is unwritable_manifest
    assert callbacks.errors == [("Generation failed", REASON)]
    statistics = collector.get_stats(case_context.evidence_id, "file_list")
    assert statistics.status == "failed"
    assert statistics.finished_at is not None
    [opened] = manager.opened
    assert is_closed(opened)
    assert file_paths(evidence_db) != []
