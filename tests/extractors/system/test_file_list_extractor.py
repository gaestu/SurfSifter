"""File List extractor without the CSV import (issue #103).

The file list comes from SleuthKit ``fls`` on an E01 image, and from nothing
else: there is no CSV import, no configuration and no ingestion phase.

- no configuration widget, no parser/worker modules, extract-only metadata;
- without ``fls``: the run fails with the "SleuthKit is required" error;
- directory evidence: refused, with a reason that offers no CSV import;
- what an older version left behind (``file_list.csv`` in the output folder,
  CSV keys in a saved configuration) is ignored;
- with ``fls``: the generator runs for the EWF paths and its result reaches
  the manifest and the run log.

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
from core.evidence_fs import MountedFS, PyEwfTskFS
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

        def __init__(self, evidence_conn, evidence_id, ewf_paths, partition_info=None):
            self.evidence_conn = evidence_conn
            self.evidence_id = evidence_id
            self.ewf_paths = ewf_paths
            self.partition_info = partition_info
            self.fls_available = True
            self.generate_calls = 0
            type(self).instances.append(self)

        def generate(self, progress_callback=None):
            self.generate_calls += 1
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
# Directory evidence has no file list
# ---------------------------------------------------------------------------

@pytest.fixture
def directory_evidence(tmp_path):
    root = tmp_path / "evidence"
    root.mkdir()
    return MountedFS(root)


def test_directory_evidence_cannot_run(extractor, directory_evidence, fls_present):
    can_run, reason = extractor.can_run_extraction(directory_evidence)

    assert can_run is False
    assert "No file list is available for directory evidence" in reason
    assert "csv" not in reason.lower()


@pytest.mark.parametrize("fls_path", [FLS_PATH, None], ids=["fls_present", "fls_missing"])
def test_run_on_directory_evidence_fails_without_generating(
    fls_path, extractor, collector, generator_stub, directory_evidence, context_config,
    tmp_path, monkeypatch,
):
    """Called in spite of ``can_run_extraction``: same error, with or without fls."""
    monkeypatch.setattr(extractor_module, "get_sleuthkit_bin", lambda name: fls_path)
    callbacks = RecordingCallbacks()
    output_dir = tmp_path / "file_list"
    _, reason = extractor.can_run_extraction(directory_evidence)

    returned = extractor.run_extraction(directory_evidence, output_dir, context_config, callbacks)

    assert returned is False
    assert len(callbacks.errors) == 1
    title, details = callbacks.errors[0]
    assert title == extractor_module.DIRECTORY_EVIDENCE_TITLE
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
    )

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

    collector.complete_run.assert_called_once_with(
        "file_list",
        context_config["evidence_id"],
        "success",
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
