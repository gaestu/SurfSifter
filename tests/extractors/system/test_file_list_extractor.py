"""File List extractor without the CSV import (issue #103).

The file list comes from SleuthKit ``fls`` on an E01 image, and from nothing
else: there is no CSV import, no configuration and no ingestion phase.

- no configuration widget, no parser/worker modules, extract-only metadata;
- without ``fls``: the run fails with the "SleuthKit is required" error;
- evidence that is neither an image nor a folder: refused, with a reason that
  offers no CSV import (a folder is listed by a walk, see
  ``test_file_list_folder.py``, issue #146);
- what an older version left behind (``file_list.csv`` in the output folder,
  CSV keys in a saved configuration) is ignored;
- with ``fls``: the generator runs for the EWF paths and its result reaches
  the manifest and the run log.

Records of a generation (issue #104), the same for a run from the Extraction
tab and for the automatic generation, which runs this extractor:

- ``manifest.json`` has the status, the ``fls`` that ran, the partition
  detection and one record per partition;
- the run log has a warning for every partition without entries, with the
  reason, and the generator writes to the run log through ``callbacks.on_log``;
- a failed generation writes ``manifest.json`` with status ``error``; a
  cancelled one writes none.

Status of a run with ``fls`` errors (issue #105):

- an ``fls`` error on a partition that can hold entries ends the run as
  ``partial`` (statistics and ``manifest.json``, with
  ``incomplete_partitions``), and a warning names the partition;
- an error on a partition that pytsk3 could not open and that has no
  entries (Microsoft reserved) leaves the run ``ok`` / ``success``;
- a run without errors is unchanged.

No test opens an image or calls ``fls``: the EWF evidence is a ``PyEwfTskFS``
created without ``__init__``, and the generator is replaced by a stub.
"""
from __future__ import annotations

import importlib
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

import extractors.system.file_list as file_list_pkg
import extractors.system.file_list.extractor as extractor_module
import extractors.system.file_list.sleuthkit_generator as generator_module
import extractors.system.file_list.ui as ui_module
from core.evidence_fs import PyEwfTskFS
from extractors.system.file_list import GenerationResult, SystemFileListExtractor
from extractors.system.file_list.sleuthkit_utils import (
    SLEUTHKIT_REQUIRED_DETAILS,
    SLEUTHKIT_REQUIRED_TITLE,
)

SRC_ROOT = Path(__file__).resolve().parents[3] / "src"
EWF_PATHS = [Path("/evidence/image.E01"), Path("/evidence/image.E02")]
FLS_PATH = "/opt/sleuthkit/bin/fls"

# One row of an FTK Imager directory listing, as the removed import read it
FTK_CSV = (
    "Filename\tFull Path\tSize (bytes)\tCreated\n"
    "cookies.sqlite\tC:\\Users\\alice\\cookies.sqlite\t100\t2024-01-01 10:00:00\n"
)

# Names that only the removed CSV import used
REMOVED_NAMES = (
    "file_list_importer",
    "FileListImporterExtractor",
    "imported_csv_path",
    "generate_from_e01",
    "force_reimport",
)


class RecordingCallbacks:
    """Extractor callbacks that keep the errors and the run log."""

    def __init__(self) -> None:
        self.errors: list[tuple[str, str]] = []
        self.logs: list[tuple[str, str]] = []

    def on_step(self, step_name):  # noqa: ARG002
        pass

    def on_progress(self, current, total, message=""):  # noqa: ARG002
        pass

    def on_log(self, message, level="info"):
        self.logs.append((level, message))

    def on_error(self, error, details=""):
        self.errors.append((error, details))

    def is_cancelled(self):
        return False

    def warnings(self) -> list[str]:
        return [message for level, message in self.logs if level == "warning"]


def fake_ewf_fs() -> PyEwfTskFS:
    """EWF evidence that passes isinstance() without opening an image."""
    fs = object.__new__(PyEwfTskFS)
    fs.ewf_paths = list(EWF_PATHS)
    return fs


def file_list_rows(conn) -> list[tuple]:
    return [tuple(row) for row in conn.execute("SELECT * FROM file_list ORDER BY id")]


def folder_content(folder: Path) -> list[str]:
    return sorted(path.name for path in folder.iterdir()) if folder.exists() else []


@pytest.fixture
def extractor():
    return SystemFileListExtractor()


@pytest.fixture
def collector(monkeypatch):
    """Stand-in for the statistics collector of the extractor."""
    stub = Mock()
    monkeypatch.setattr(SystemFileListExtractor, "_get_statistics_collector", lambda self: stub)
    return stub


@pytest.fixture
def fls_missing(monkeypatch):
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: None)


@pytest.fixture
def fls_present(monkeypatch):
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: FLS_PATH)


@pytest.fixture
def generator_stub(monkeypatch):
    """Replace the generator (imported inside run_extraction); record its use."""

    class StubGenerator:
        instances: list["StubGenerator"] = []
        result = GenerationResult(
            success=True,
            total_files=0,
            partitions_processed=0,
            duration_seconds=0.0,
        )

        def __init__(self, evidence_conn, evidence_id, ewf_paths, tool_calls=None, is_cancelled=None):
            self.evidence_conn = evidence_conn
            self.evidence_id = evidence_id
            self.ewf_paths = ewf_paths
            self.tool_calls = tool_calls
            self.is_cancelled = is_cancelled
            self.fls_available = True
            self.generate_calls = 0
            self.log_callbacks = []
            type(self).instances.append(self)

        def generate(self, progress_callback=None, log_callback=None):
            self.generate_calls += 1
            self.log_callbacks.append(log_callback)
            if log_callback is not None:
                log_callback("Using fls: stub", "info")
            if progress_callback is not None:
                progress_callback(1, 1, "listing")
            return type(self).result

    monkeypatch.setattr(generator_module, "SleuthKitFileListGenerator", StubGenerator)
    return StubGenerator


@pytest.fixture
def context_config(case_context, evidence_db):
    """The evidence context the application puts into the configuration."""
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


# ---------------------------------------------------------------------------
# No configuration, no import code
# ---------------------------------------------------------------------------

def test_there_is_no_configuration_widget(extractor):
    assert extractor.get_config_widget(None) is None
    assert not hasattr(file_list_pkg, "FileListConfigWidget")
    assert not hasattr(ui_module, "FileListConfigWidget")
    assert "FileListConfigWidget" not in file_list_pkg.__all__


@pytest.mark.parametrize("module_name", ["parser", "worker"])
def test_csv_import_modules_are_gone(module_name):
    with pytest.raises(ImportError):
        importlib.import_module(f"extractors.system.file_list.{module_name}")


def test_metadata_is_extract_only_and_names_no_csv_source(extractor):
    metadata = extractor.metadata

    assert metadata.name == "file_list"
    assert metadata.can_extract is True
    assert metadata.can_ingest is False
    description = metadata.description.lower()
    for word in ("csv", "ftk", "encase"):
        assert word not in description
    assert "fls" in description


def test_no_source_file_names_the_removed_import():
    """The alias, the registry name and the configuration keys of the CSV import are gone."""
    assert SRC_ROOT.is_dir()
    source_files = sorted(SRC_ROOT.rglob("*.py"))
    assert source_files

    found = [
        f"{path.relative_to(SRC_ROOT)}: {name}"
        for path in source_files
        for name in REMOVED_NAMES
        if name in path.read_text(encoding="utf-8", errors="replace")
    ]

    assert found == []


# ---------------------------------------------------------------------------
# fls is required
# ---------------------------------------------------------------------------

def test_run_without_fls_fails_with_the_sleuthkit_error(
    extractor, collector, generator_stub, fls_missing, context_config, tmp_path
):
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is False
    assert callbacks.errors == [(SLEUTHKIT_REQUIRED_TITLE, SLEUTHKIT_REQUIRED_DETAILS)]
    title, details = callbacks.errors[0]
    assert "csv" not in f"{title} {details}".lower()
    assert "fls" in details
    assert generator_stub.instances == []
    assert not output_dir.exists()
    collector.start_run.assert_called_once()
    collector.complete_run.assert_called_once_with(
        "file_list", context_config["evidence_id"], "failed"
    )


def test_missing_fls_does_not_make_the_extractor_unavailable(extractor, fls_missing):
    """``can_run_extraction`` stays True without fls, by design.

    A batch run lists an extractor that cannot run as skipped. A missing fls
    is not a reason to skip: the file list is required, so the run starts and
    fails with the "SleuthKit is required" error, and the batch reports File
    List as failed.
    """
    assert extractor.can_run_extraction(None) == (True, "")
    assert extractor.can_run_extraction(fake_ewf_fs()) == (True, "")


def test_ewf_evidence_can_run_with_fls(extractor, fls_present):
    assert extractor.can_run_extraction(None) == (True, "")
    assert extractor.can_run_extraction(fake_ewf_fs()) == (True, "")


def test_run_without_evidence_reports_that_none_is_mounted(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    callbacks = RecordingCallbacks()

    returned = extractor.run_extraction(None, tmp_path / "file_list", context_config, callbacks)

    assert returned is False
    assert [title for title, _ in callbacks.errors] == ["No evidence mounted"]
    assert generator_stub.instances == []


# ---------------------------------------------------------------------------
# Evidence that is neither an image nor a folder has no file list
# ---------------------------------------------------------------------------

class OtherEvidence:
    """Evidence of a kind the File List extractor does not know."""


@pytest.fixture
def other_evidence():
    return OtherEvidence()


def test_other_evidence_cannot_run(extractor, other_evidence, fls_present):
    can_run, reason = extractor.can_run_extraction(other_evidence)

    assert can_run is False
    assert "No file list is available for this evidence" in reason
    assert "csv" not in reason.lower()


@pytest.mark.parametrize("fls_path", [FLS_PATH, None], ids=["fls_present", "fls_missing"])
def test_run_on_other_evidence_fails_without_generating(
    fls_path, extractor, collector, generator_stub, other_evidence, context_config,
    tmp_path, monkeypatch,
):
    """Called in spite of ``can_run_extraction``: same error, with or without fls."""
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: fls_path)
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"
    _, reason = extractor.can_run_extraction(other_evidence)

    returned = extractor.run_extraction(other_evidence, output_dir, context_config, callbacks)

    assert returned is False
    assert len(callbacks.errors) == 1
    title, details = callbacks.errors[0]
    assert title == extractor_module.UNSUPPORTED_EVIDENCE_TITLE
    assert reason == f"{title}. {details}"
    assert "csv" not in f"{title} {details}".lower()
    assert generator_stub.instances == []
    assert not output_dir.exists()
    collector.complete_run.assert_called_once_with(
        "file_list", context_config["evidence_id"], "failed"
    )


# ---------------------------------------------------------------------------
# What an older version left behind
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("with_csv", [False, True], ids=["no_csv", "leftover_csv"])
@pytest.mark.parametrize(
    "manifest",
    [None, {"source": "csv_import"}, {"source": "fls_generation"}],
    ids=["no_manifest", "csv_manifest", "fls_manifest"],
)
def test_there_is_no_ingestion_phase(extractor, tmp_path, with_csv, manifest):
    output_dir = tmp_path / "file_list"
    output_dir.mkdir()
    if with_csv:
        (output_dir / "file_list.csv").write_text(FTK_CSV)
    if manifest is not None:
        (output_dir / "manifest.json").write_text(json.dumps(manifest))

    can_run, reason = extractor.can_run_ingestion(output_dir)

    assert can_run is False
    assert reason
    assert "csv" not in reason.lower()


def test_leftover_csv_is_not_ingested(extractor, case_context, evidence_db, tmp_path):
    """A case of an older version keeps its ``file_list.csv``; nothing reads it."""
    output_dir = tmp_path / "file_list"
    output_dir.mkdir()
    leftover = output_dir / "file_list.csv"
    leftover.write_text(FTK_CSV)
    callbacks = RecordingCallbacks()

    returned = extractor.run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, {}, callbacks
    ).counts

    assert returned == {}
    assert file_list_rows(evidence_db) == []
    assert callbacks.errors == []
    assert leftover.read_text() == FTK_CSV
    assert folder_content(output_dir) == ["file_list.csv"]


def test_leftover_csv_does_not_count_as_existing_output(extractor, tmp_path):
    """Otherwise the application would offer to delete the output folder."""
    output_dir = tmp_path / "file_list"
    output_dir.mkdir()
    (output_dir / "file_list.csv").write_text(FTK_CSV)

    assert extractor.has_existing_output(output_dir) is False


def test_csv_keys_of_an_old_configuration_are_inert(
    extractor, collector, generator_stub, fls_present, context_config, evidence_db, tmp_path
):
    """A saved configuration may still hold the keys of the CSV import."""
    csv_path = tmp_path / "export" / "listing.csv"
    csv_path.parent.mkdir()
    csv_path.write_text(FTK_CSV)
    config = {
        **context_config,
        "imported_csv_path": str(csv_path),
        "generate_from_e01": False,
        "force_reimport": True,
        "import_source": "ftk",
    }
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, config, callbacks)

    assert returned is True
    assert callbacks.errors == []
    assert len(generator_stub.instances) == 1
    assert generator_stub.instances[0].generate_calls == 1
    # No copy of the CSV in the output folder, and none of its rows in the database
    assert folder_content(output_dir) == ["manifest.json"]
    assert json.loads((output_dir / "manifest.json").read_text())["source"] == "fls_generation"
    assert file_list_rows(evidence_db) == []
    assert csv_path.read_text() == FTK_CSV


# ---------------------------------------------------------------------------
# Generation
# ---------------------------------------------------------------------------

def test_the_generator_asks_the_callbacks_for_a_cancel(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """fls is ended on a cancel also while it writes nothing (#190)."""
    callbacks = RecordingCallbacks()

    extractor.run_extraction(fake_ewf_fs(), tmp_path / "file_list", context_config, callbacks)

    (generator,) = generator_stub.instances
    assert generator.is_cancelled == callbacks.is_cancelled


def test_generation_lists_every_partition_and_logs_fls_errors(
    extractor, collector, generator_stub, fls_present, context_config, evidence_db, tmp_path
):
    fls_errors = [
        {"partition": 2, "pass_type": "allocated", "exit_code": 1, "stderr": "read error"},
        {"partition": 3, "pass_type": "deleted", "exit_code": 2, "stderr": "bad block"},
    ]
    generator_stub.result = GenerationResult(
        success=True,
        total_files=30,
        partitions_processed=2,
        duration_seconds=1.5,
        partition_stats={1: 10, 2: 20},
        fls_errors=fls_errors,
    )
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is True
    assert callbacks.errors == []

    assert len(generator_stub.instances) == 1
    generator = generator_stub.instances[0]
    assert generator.evidence_conn is evidence_db
    assert generator.evidence_id == context_config["evidence_id"]
    assert generator.ewf_paths == EWF_PATHS
    assert generator.generate_calls == 1

    assert folder_content(output_dir) == ["manifest.json"]
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["source"] == "fls_generation"
    assert manifest["total_files"] == 30
    assert manifest["partitions_processed"] == 2
    # JSON object keys are strings
    assert manifest["partition_stats"] == {"1": 10, "2": 20}
    assert manifest["fls_errors"] == fls_errors

    fls_warnings = [message for message in callbacks.warnings() if message.startswith("fls warning")]
    assert len(fls_warnings) == len(fls_errors)
    assert "partition 2" in fls_warnings[0] and "exit code 1" in fls_warnings[0]
    assert "partition 3" in fls_warnings[1] and "exit code 2" in fls_warnings[1]

    # No partition record says that these partitions cannot hold entries:
    # the run is partial (issue #105)
    assert manifest["status"] == "partial"
    assert manifest["incomplete_partitions"] == [2, 3]
    collector.complete_run.assert_called_once_with(
        "file_list",
        context_config["evidence_id"],
        "partial",
        discovered={"files": 30},
        ingested={"records": 30},
    )


def test_generation_without_fls_errors_logs_no_warning(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    generator_stub.result = GenerationResult(
        success=True,
        total_files=5,
        partitions_processed=1,
        duration_seconds=0.1,
        partition_stats={1: 5},
    )
    callbacks = RecordingCallbacks()

    returned = extractor.run_extraction(
        fake_ewf_fs(), tmp_path / "file_list", context_config, callbacks
    )

    assert returned is True
    assert callbacks.warnings() == []


# ---------------------------------------------------------------------------
# Records of a generation (issue #104)
# ---------------------------------------------------------------------------

TOOLS = {"fls": {"path": FLS_PATH, "version": "The Sleuth Kit ver 4.12.1"}}
DETECTION = {"method": "pytsk3", "sleuthkit_version": "4.14.0"}


def partition_record(
    index, description, entries, reason=None, readable=True, fls_failed=False, completed=True
):
    """One record as the generator returns it in ``GenerationResult.partitions``."""
    return {
        "index": index,
        "description": description,
        "offset": 1048576 * index,
        "length": 1048576,
        "block_size": 512,
        "filesystem_readable": readable,
        "entries_added": entries,
        "entries": entries,
        "listed": entries > 0,
        "completed": completed,
        "fls_failed": fls_failed,
        "reason": reason,
    }


RESERVED_REASON = (
    "pytsk3 could not open a file system on the partition; "
    "fls failed (allocated pass: exit code 1: Possible encryption detected)"
)
EMPTY_REASON = "fls ran without error and reported no entries"


def test_manifest_records_status_tool_detection_and_partitions(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    partitions = [
        partition_record(1, "EFI system partition", 10),
        partition_record(2, "Microsoft reserved partition", 0, RESERVED_REASON, readable=False, fls_failed=True),
        partition_record(3, "Basic data partition", 20),
    ]
    fls_errors = [
        {"partition": 2, "pass_type": "allocated", "exit_code": 1, "stderr": "Possible encryption detected"},
    ]
    generator_stub.result = GenerationResult(
        success=True,
        total_files=30,
        partitions_processed=3,
        duration_seconds=1.5,
        partition_stats={1: 10, 2: 0, 3: 20},
        fls_errors=fls_errors,
        partitions=partitions,
        tools=TOOLS,
        partition_detection=DETECTION,
    )
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is True
    assert folder_content(output_dir) == ["manifest.json"]
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["source"] == "fls_generation"
    assert manifest["status"] == "ok"
    assert manifest["error"] is None
    # The reserved partition has no file system: its fls error does not count
    assert manifest["incomplete_partitions"] == []
    assert manifest["run_id"]
    assert manifest["tools"] == TOOLS
    assert manifest["partition_detection"] == DETECTION
    assert manifest["partitions"] == partitions
    # Kept from before
    assert manifest["total_files"] == 30
    assert manifest["partitions_processed"] == 3
    assert manifest["partition_stats"] == {"1": 10, "2": 0, "3": 20}
    assert manifest["fls_errors"] == fls_errors

    assert ("info", "Added 30 entries in 1.5s; 2 of 3 partition(s) are in the file list") in callbacks.logs


def test_partition_without_entries_is_named_in_the_run_log_with_the_reason(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    generator_stub.result = GenerationResult(
        success=True,
        total_files=10,
        partitions_processed=4,
        duration_seconds=0.5,
        partition_stats={1: 10, 2: 0, 3: 0, 4: 0},
        fls_errors=[
            {"partition": 2, "pass_type": "allocated", "exit_code": 1, "stderr": "Possible encryption detected"},
        ],
        partitions=[
            partition_record(1, "EFI system partition", 10),
            partition_record(2, "Microsoft reserved partition", 0, RESERVED_REASON, readable=False, fls_failed=True),
            partition_record(3, "", 0, EMPTY_REASON),
            partition_record(4, "Basic data partition", 0, None),
        ],
        tools=TOOLS,
        partition_detection=DETECTION,
    )
    callbacks = RecordingCallbacks()

    returned = extractor.run_extraction(
        fake_ewf_fs(), tmp_path / "file_list", context_config, callbacks
    )

    assert returned is True
    assert callbacks.errors == []
    assert callbacks.warnings() == [
        "fls warning: partition 2 (allocated) exit code 1: Possible encryption detected",
        f"Partition 2 (Microsoft reserved partition) has no entries in the file list: {RESERVED_REASON}",
        f"Partition 3 (no description) has no entries in the file list: {EMPTY_REASON}",
        "Partition 4 (Basic data partition) has no entries in the file list: unknown reason",
    ]
    # The partition with entries is not named
    assert not [message for message in callbacks.warnings() if message.startswith("Partition 1")]


def test_text_from_the_evidence_is_escaped_in_the_run_log_and_kept_in_the_manifest(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """A partition name is written on the disk: it must not format or forge a log line."""
    description = "<b>EFI</b>\n[file_list] Partition 9 is fine"
    stderr = "<i>cannot</i> read\nsecond line"
    generator_stub.result = GenerationResult(
        success=True,
        total_files=10,
        partitions_processed=2,
        duration_seconds=0.5,
        partition_stats={1: 10, 2: 0},
        fls_errors=[{"partition": 2, "pass_type": "allocated", "exit_code": 1, "stderr": stderr}],
        partitions=[
            partition_record(1, "EFI system partition", 10),
            partition_record(2, description, 0, EMPTY_REASON),
        ],
        tools=TOOLS,
        partition_detection=DETECTION,
    )
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is True
    assert callbacks.warnings() == [
        "fls warning: partition 2 (allocated) exit code 1: \\x3ci\\x3ecannot\\x3c/i\\x3e read",
        "Partition 2 (\\x3cb\\x3eEFI\\x3c/b\\x3e\\n[file_list] Partition 9 is fine) "
        f"has no entries in the file list: {EMPTY_REASON}",
        # The partition can be opened, so the run is partial (issue #105)
        "The file list is incomplete, entries can be missing: fls failed on partition 2 "
        "(\\x3cb\\x3eEFI\\x3c/b\\x3e\\n[file_list] Partition 9 is fine): "
        "allocated pass, exit code 1: \\x3ci\\x3ecannot\\x3c/i\\x3e read",
    ]
    for message in callbacks.warnings():
        assert "\n" not in message and "<" not in message

    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["partitions"][1]["description"] == description
    assert manifest["fls_errors"][0]["stderr"] == stderr


def test_generator_writes_to_the_run_log_through_the_callbacks(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    callbacks = RecordingCallbacks()

    extractor.run_extraction(fake_ewf_fs(), tmp_path / "file_list", context_config, callbacks)

    generator = generator_stub.instances[0]
    assert generator.log_callbacks == [callbacks.on_log]
    assert ("info", "Using fls: stub") in callbacks.logs


def test_failed_generation_writes_the_manifest_and_reports_the_error(
    extractor, collector, generator_stub, fls_present, context_config, evidence_db, tmp_path
):
    error = "No partition of the image could be listed. Partition 1: fls failed (allocated pass: exit code 1)."
    partitions = [
        partition_record(1, "Basic data partition", 0, "fls failed (allocated pass: exit code 1)", fls_failed=True),
    ]
    fls_errors = [{"partition": 1, "pass_type": "allocated", "exit_code": 1, "stderr": "(no stderr)"}]
    generator_stub.result = GenerationResult(
        success=False,
        total_files=0,
        partitions_processed=1,
        duration_seconds=0.2,
        error_message=error,
        partition_stats={1: 0},
        fls_errors=fls_errors,
        partitions=partitions,
        tools=TOOLS,
        partition_detection=DETECTION,
    )
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is False
    assert callbacks.errors == [("Generation failed", error)]
    # The warnings are in the run log of a failed generation too
    assert callbacks.warnings() == [
        "fls warning: partition 1 (allocated) exit code 1",
        "Partition 1 (Basic data partition) has no entries in the file list: "
        "fls failed (allocated pass: exit code 1)",
    ]

    assert folder_content(output_dir) == ["manifest.json"]
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "error"
    assert manifest["error"] == error
    assert manifest["partitions"] == partitions
    assert manifest["fls_errors"] == fls_errors
    assert manifest["tools"] == TOOLS
    assert manifest["partition_detection"] == DETECTION
    assert manifest["total_files"] == 0

    collector.complete_run.assert_called_once_with(
        "file_list", context_config["evidence_id"], "failed"
    )
    assert file_list_rows(evidence_db) == []


def test_failed_generation_without_error_text_reports_unknown_error(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    generator_stub.result = GenerationResult(
        success=False, total_files=0, partitions_processed=0, duration_seconds=0.0
    )
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is False
    assert callbacks.errors == [("Generation failed", "Unknown error")]
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "error"
    assert manifest["error"] is None
    assert manifest["partitions"] == []


def test_failed_generation_replaces_the_manifest_of_an_earlier_run(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    output_dir = tmp_path / "file_list"
    generator_stub.result = GenerationResult(
        success=True, total_files=5, partitions_processed=1, duration_seconds=0.1,
        partitions=[partition_record(1, "NTFS", 5)], tools=TOOLS, partition_detection=DETECTION,
    )
    assert extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, RecordingCallbacks())
    assert json.loads((output_dir / "manifest.json").read_text())["status"] == "ok"

    generator_stub.result = GenerationResult(
        success=False, total_files=0, partitions_processed=0, duration_seconds=0.1,
        error_message="Partition detection failed (OSError: unable to open image)",
        tools=TOOLS, partition_detection=DETECTION,
    )
    assert not extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, RecordingCallbacks())

    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "error"
    assert manifest["error"] == "Partition detection failed (OSError: unable to open image)"


def test_cancelled_generation_records_how_far_it_got(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path, monkeypatch
):
    """The rows written before Cancel stay, so the manifest must belong to this run."""
    output_dir = tmp_path / "file_list"
    output_dir.mkdir()
    (output_dir / "manifest.json").write_text(
        json.dumps({"source": "fls_generation", "status": "ok", "run_id": "earlier"})
    )
    stopped = "the generation stopped before the partition was listed completely (cancelled by the user)"
    partial = GenerationResult(
        success=False,
        total_files=12,
        partitions_processed=1,
        duration_seconds=0.4,
        error_message="Generation cancelled by user",
        partition_stats={1: 10, 2: 2},
        cancelled=True,
        partitions=[
            partition_record(1, "EFI system partition", 10),
            partition_record(2, "Basic data partition", 2, stopped, completed=False),
            partition_record(3, "Recovery", 0, stopped, completed=False),
        ],
        tools=TOOLS,
        partition_detection=DETECTION,
    )

    def cancelled(self, progress_callback=None, log_callback=None):
        raise generator_module.GenerationCancelled("Generation cancelled by user", partial)

    monkeypatch.setattr(generator_stub, "generate", cancelled)
    callbacks = RecordingCallbacks()

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is False
    assert callbacks.errors == []
    assert callbacks.warnings() == [
        "Generation cancelled by user",
        f"Partition 2 (Basic data partition) is not listed completely (2 entries): {stopped}",
        f"Partition 3 (Recovery) is not listed completely (0 entries): {stopped}",
    ]
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "cancelled"
    assert manifest["run_id"] != "earlier"
    assert manifest["error"] == "Generation cancelled by user"
    assert manifest["record_count"] == 12
    assert [part["completed"] for part in manifest["partitions"]] == [True, False, False]
    assert manifest["tools"] == TOOLS
    collector.complete_run.assert_called_once_with(
        "file_list", context_config["evidence_id"], "cancelled"
    )


@pytest.mark.parametrize("earlier_manifest", [False, True], ids=["first_run", "after_a_run"])
def test_cancellation_without_a_result_writes_no_manifest(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path, monkeypatch,
    earlier_manifest,
):
    output_dir = tmp_path / "file_list"
    earlier = {"source": "fls_generation", "status": "ok", "run_id": "earlier"}
    if earlier_manifest:
        output_dir.mkdir()
        (output_dir / "manifest.json").write_text(json.dumps(earlier))

    def cancelled(self, progress_callback=None, log_callback=None):
        raise InterruptedError("Generation cancelled by user")

    monkeypatch.setattr(generator_stub, "generate", cancelled)
    callbacks = RecordingCallbacks()

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is False
    assert callbacks.errors == []
    assert callbacks.warnings() == ["Generation cancelled by user"]
    if earlier_manifest:
        assert json.loads((output_dir / "manifest.json").read_text()) == earlier
    else:
        assert not output_dir.exists()
    collector.complete_run.assert_called_once_with(
        "file_list", context_config["evidence_id"], "cancelled"
    )


def test_cancel_request_stops_the_generation_at_the_next_progress_report(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """The stub reports progress once; a pending Cancel makes that report raise."""

    class CancelledCallbacks(RecordingCallbacks):
        def is_cancelled(self):
            return True

    callbacks = CancelledCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is False
    assert generator_stub.instances[0].generate_calls == 1
    assert callbacks.errors == []
    assert callbacks.warnings() == ["Generation cancelled by user"]
    assert not output_dir.exists()
    collector.complete_run.assert_called_once_with(
        "file_list", context_config["evidence_id"], "cancelled"
    )


# ---------------------------------------------------------------------------
# Status of a run with fls errors (issue #105)
# ---------------------------------------------------------------------------

RESERVED_ERROR = {
    "partition": 2, "pass_type": "allocated", "exit_code": 1,
    "stderr": "Possible encryption detected (High entropy (8.00))",
}
WINDOWS_ERROR = {
    "partition": 3, "pass_type": "deleted", "exit_code": 1, "stderr": "Cannot read block 42\nmore",
}


def run_with(extractor, generator_stub, context_config, tmp_path, fls_errors, partitions):
    """Run the extractor on a generator result; return (returned, manifest, callbacks)."""
    generator_stub.result = GenerationResult(
        success=True,
        total_files=sum(part["entries_added"] for part in partitions),
        partitions_processed=len(partitions),
        duration_seconds=0.5,
        partition_stats={part["index"]: part["entries_added"] for part in partitions},
        fls_errors=fls_errors,
        partitions=partitions,
        tools=TOOLS,
        partition_detection=DETECTION,
    )
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"
    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)
    manifest = json.loads((output_dir / "manifest.json").read_text())
    return returned, manifest, callbacks


def statistics_status(collector) -> str:
    collector.complete_run.assert_called_once()
    return collector.complete_run.call_args.args[2]


INCOMPLETE_LINES = "The file list is incomplete"


def test_fls_error_on_a_readable_partition_makes_the_run_partial(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """fls failed in both passes on a partition with a file system: its entries are missing."""
    error = dict(WINDOWS_ERROR, pass_type="allocated")
    returned, manifest, callbacks = run_with(
        extractor, generator_stub, context_config, tmp_path,
        [error, WINDOWS_ERROR],
        [
            partition_record(1, "EFI system partition", 10),
            partition_record(3, "Basic data partition", 0, "fls failed", fls_failed=True),
        ],
    )

    assert returned is True
    assert callbacks.errors == []
    assert manifest["status"] == "partial"
    assert manifest["error"] is None
    assert manifest["incomplete_partitions"] == [3]
    assert statistics_status(collector) == "partial"
    assert callbacks.warnings()[-1] == (
        "The file list is incomplete, entries can be missing: fls failed on partition 3 "
        "(Basic data partition): allocated pass, exit code 1: Cannot read block 42; "
        "deleted pass, exit code 1: Cannot read block 42"
    )


def test_fls_error_on_a_partition_with_entries_makes_the_run_partial(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """The allocated pass listed entries, the deleted pass failed."""
    returned, manifest, callbacks = run_with(
        extractor, generator_stub, context_config, tmp_path,
        [WINDOWS_ERROR],
        [
            partition_record(1, "EFI system partition", 10),
            partition_record(3, "Basic data partition", 20, fls_failed=True),
        ],
    )

    assert returned is True
    assert manifest["status"] == "partial"
    assert manifest["incomplete_partitions"] == [3]
    assert statistics_status(collector) == "partial"
    assert any(INCOMPLETE_LINES in message for message in callbacks.warnings())


def test_fls_error_on_an_unreadable_partition_with_entries_makes_the_run_partial(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """pytsk3 could not open it, but fls listed entries: some can be missing."""
    error = dict(WINDOWS_ERROR, partition=2)
    returned, manifest, _callbacks = run_with(
        extractor, generator_stub, context_config, tmp_path,
        [error],
        [
            partition_record(1, "EFI system partition", 10),
            partition_record(2, "", 5, readable=False, fls_failed=True),
        ],
    )

    assert returned is True
    assert manifest["status"] == "partial"
    assert manifest["incomplete_partitions"] == [2]
    assert statistics_status(collector) == "partial"


def test_fls_error_on_a_partition_without_file_system_keeps_the_run_successful(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """Microsoft reserved: pytsk3 cannot open it and fls lists nothing; no entry is missing."""
    returned, manifest, callbacks = run_with(
        extractor, generator_stub, context_config, tmp_path,
        [RESERVED_ERROR, dict(RESERVED_ERROR, pass_type="deleted")],
        [
            partition_record(1, "EFI system partition", 10),
            partition_record(2, "Microsoft reserved partition", 0, RESERVED_REASON, readable=False, fls_failed=True),
            partition_record(3, "Basic data partition", 20),
        ],
    )

    assert returned is True
    assert manifest["status"] == "ok"
    assert manifest["incomplete_partitions"] == []
    assert statistics_status(collector) == "success"
    # The partition is still named in the run log, with the fls error
    warnings = callbacks.warnings()
    assert len([message for message in warnings if message.startswith("fls warning: partition 2")]) == 2
    assert any(message.startswith("Partition 2 (Microsoft reserved partition) has no entries") for message in warnings)
    assert not any(INCOMPLETE_LINES in message for message in warnings)


def test_reserved_and_readable_partition_errors_name_only_the_readable_one(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    returned, manifest, callbacks = run_with(
        extractor, generator_stub, context_config, tmp_path,
        [RESERVED_ERROR, WINDOWS_ERROR],
        [
            partition_record(1, "EFI system partition", 10),
            partition_record(2, "Microsoft reserved partition", 0, RESERVED_REASON, readable=False, fls_failed=True),
            partition_record(3, "Basic data partition", 20, fls_failed=True),
        ],
    )

    assert returned is True
    assert manifest["status"] == "partial"
    assert manifest["incomplete_partitions"] == [3]
    assert statistics_status(collector) == "partial"
    incomplete = [message for message in callbacks.warnings() if INCOMPLETE_LINES in message]
    assert len(incomplete) == 1
    assert "partition 3" in incomplete[0] and "partition 2" not in incomplete[0]


def test_run_without_fls_errors_is_unchanged(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    returned, manifest, callbacks = run_with(
        extractor, generator_stub, context_config, tmp_path,
        [],
        [
            partition_record(1, "EFI system partition", 10),
            partition_record(3, "Basic data partition", 20),
        ],
    )

    assert returned is True
    assert manifest["status"] == "ok"
    assert manifest["incomplete_partitions"] == []
    collector.complete_run.assert_called_once_with(
        "file_list",
        context_config["evidence_id"],
        "success",
        discovered={"files": 30},
        ingested={"records": 30},
    )
    assert callbacks.warnings() == []


def test_failed_and_cancelled_runs_name_no_incomplete_partition(
    extractor, collector, generator_stub, fls_present, context_config, tmp_path
):
    """The partial rule applies to a run that ended; a failed one stays failed (#104)."""
    generator_stub.result = GenerationResult(
        success=False,
        total_files=0,
        partitions_processed=1,
        duration_seconds=0.1,
        error_message="No partition of the image could be listed. Partition 3: fls failed.",
        fls_errors=[WINDOWS_ERROR],
        partitions=[partition_record(3, "Basic data partition", 0, "fls failed", fls_failed=True)],
        tools=TOOLS,
        partition_detection=DETECTION,
    )
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"

    returned = extractor.run_extraction(fake_ewf_fs(), output_dir, context_config, callbacks)

    assert returned is False
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "error"
    assert manifest["incomplete_partitions"] == []
    assert statistics_status(collector) == "failed"
