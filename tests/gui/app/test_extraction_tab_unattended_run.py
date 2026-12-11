"""Unattended run of an extractor in the Extraction tab (issue #104).

The automatic file list generation when an image is added is
``ExtractionTab.run_extractor_unattended("file_list")``: the File List
extractor runs through ``ExtractionWorker`` as for a run from the tab, so both
leave the same records. Covered here, on a real case folder with a real
evidence database and audit logger:

- a successful run returns ``success`` and writes the ``process_log`` row
  (``extract:file_list``, finished, exit code 0), the evidence log,
  ``manifest.json`` in the File List output folder and the file list rows;
- the unattended run and a manual run from the tab list the same partitions
  with the same numbers;
- a failed generation returns ``failed`` with the extractor's error, and has
  its ``process_log`` row (exit code 1) and its manifest (status ``error``);
- what cannot start returns ``failed`` with the reason: unknown extractor, no
  case context, evidence that cannot be opened, existing output, a run that
  is already active;
- directory evidence is listed by a walk of the folder, without SleuthKit
  (issue #146): same records, rows without a partition number, and the
  status row of the File List card says so;
- an exception in the extractor returns ``failed`` with its first line;
- Cancel returns ``cancelled`` at once and the worker is cleaned up when it
  ends;
- no message box is shown by an unattended run.

Issue #105: a run in which ``fls`` failed on a partition with a file system
returns ``partial`` (``manifest.json`` status ``partial``); an error on the
reserved partition alone does not. The File List card has its status row
once the case is set, built again after a File List run.

No test opens an image or calls the real ``fls``: the evidence is a
``PyEwfTskFS`` created without ``__init__``, the partition detection is
replaced, and ``fls`` is a script (``tests.fixtures.fake_fls``).
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from PySide6.QtWidgets import QMessageBox, QProgressDialog

import extractors.system.file_list.extractor as extractor_module
import extractors.system.file_list.sleuthkit_generator as generator_module
from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.extraction import ExtractionTab
from app.features.extraction.tab import UnattendedRunOutcome
from core.audit_logging import AuditLogger
from core.database import slugify_label
from core.evidence_fs import MountedFS, PyEwfTskFS
from extractors.system.file_list.sleuthkit_generator import NO_PARTITION_LISTED
from tests.fixtures.fake_fls import FAKE_FLS_VERSION, FakeFls, partition

pytestmark = [
    pytest.mark.gui_offscreen,
    pytest.mark.skipif(sys.platform == "win32", reason="the fake fls is a shell script"),
]

TIMEOUT_MS = 20000
EWF_PATHS = [Path("/evidence/image.E01")]
EFI, RESERVED, WINDOWS = 2048, 206848, 239616
PROGRESS = {"progress_title": "Auto File List Generation", "progress_text": "Generating file list"}


def fake_ewf_fs() -> PyEwfTskFS:
    """EWF evidence that passes isinstance() without opening an image."""
    fs = object.__new__(PyEwfTskFS)
    fs.ewf_paths = list(EWF_PATHS)
    return fs


@pytest.fixture
def fast_tool_probes(monkeypatch):
    """External tool version probes are irrelevant here and take seconds."""
    import core.tool_discovery as tool_discovery

    monkeypatch.setattr(tool_discovery, "get_tool_version", lambda cmd: None)


@pytest.fixture
def boxes(monkeypatch):
    """No message box may be shown; ``boxes.allow_information()`` records that one."""
    information: list[tuple] = []

    def unexpected(name):
        def box(*args, **kwargs):  # noqa: ARG001
            raise AssertionError(f"unexpected QMessageBox.{name}: {args[1:3]}")
        return staticmethod(box)

    for name in ("warning", "critical", "information", "question"):
        monkeypatch.setattr(QMessageBox, name, unexpected(name))
    monkeypatch.setattr(QMessageBox, "exec", lambda self: pytest.fail("unexpected QMessageBox.exec"))

    def allow_information():
        monkeypatch.setattr(
            QMessageBox,
            "information",
            staticmethod(lambda *args, **kwargs: information.append(args[1:3])),
        )
        return information

    return SimpleNamespace(information=information, allow_information=allow_information)


@pytest.fixture
def fake_fls(tmp_path, monkeypatch) -> FakeFls:
    fls = FakeFls(tmp_path / "sleuthkit")
    for module in (extractor_module, generator_module):
        monkeypatch.setattr(module, "get_sleuthkit_bin", lambda name: str(fls.path))
    return fls


@pytest.fixture
def three_partitions(fake_fls, monkeypatch):
    """EFI and Windows partitions that fls lists, a reserved one without file system."""
    partitions = [
        partition(1, EFI, "EFI system partition"),
        partition(2, RESERVED, "Microsoft reserved partition", readable=False),
        partition(3, WINDOWS),
    ]
    monkeypatch.setattr(generator_module, "list_ewf_partitions", lambda ewf_paths: partitions)
    fake_fls.set_listing(EFI, allocated=["/EFI/Boot/bootx64.efi"])
    fake_fls.set_failure(RESERVED, stderr="Possible encryption detected (High entropy (8.00))")
    fake_fls.set_listing(WINDOWS, allocated=["/Users/a/History", "/Users/a/Cookies"])
    return partitions


@pytest.fixture
def env(case_context, fast_tool_probes, boxes):
    discard_case_stats_cache(case_context.case_db_path)
    data = CaseDataAccess(case_context.case_dir, case_context.case_db_path)
    audit = AuditLogger()
    audit.set_case(case_context.case_dir, "CASE-1", case_context.case_db_path)
    evidence = {
        "id": case_context.evidence_id,
        "label": case_context.evidence_label,
        "source_path": str(EWF_PATHS[0]),
    }
    yield SimpleNamespace(
        ctx=case_context,
        data=data,
        audit=audit,
        evidence=evidence,
        case=SimpleNamespace(
            workspace_dir=str(case_context.case_dir),
            database_path=str(case_context.case_db_path),
        ),
        output_dir=(
            case_context.case_dir / "evidences"
            / slugify_label(case_context.evidence_label, case_context.evidence_id) / "file_list"
        ),
        evidence_log=case_context.case_dir / "logs" / f"evidence_{case_context.evidence_id}.log",
    )
    audit.close()
    data.close()
    case_context.manager.close_all()
    discard_case_stats_cache(case_context.case_db_path)


@pytest.fixture
def tab(qtbot, env):
    tab = ExtractionTab(env.ctx.evidence_id, env.data)
    qtbot.addWidget(tab)
    tab.set_current_case(
        case=env.case,
        evidence=env.evidence,
        evidence_fs=fake_ewf_fs(),
        db_manager=env.ctx.manager,
        audit_logger=env.audit,
    )
    yield tab
    qtbot.waitUntil(lambda: not tab._active_workers, timeout=TIMEOUT_MS)
    tab.shutdown()


def evidence_rows(env, sql: str) -> list[tuple]:
    """Read the evidence database with a connection of its own."""
    db_path = env.ctx.manager.evidence_db_path(env.ctx.evidence_id, env.ctx.evidence_label)
    conn = sqlite3.connect(db_path)
    try:
        return [tuple(row) for row in conn.execute(sql)]
    finally:
        conn.close()


def process_log_rows(env) -> list[tuple]:
    """The rows of the runs; the rows of the fls calls are in fls_rows."""
    return evidence_rows(
        env,
        "SELECT task, extractor_name, exit_code, finished_at_utc IS NOT NULL, run_id IS NOT NULL "
        "FROM process_log WHERE COALESCE(extractor_name, '') NOT LIKE '%:%' ORDER BY id",
    )


def fls_rows(env) -> list[tuple]:
    """The rows of the fls calls (#126): one per partition and pass."""
    return evidence_rows(
        env,
        "SELECT extractor_name, exit_code, run_id FROM process_log "
        "WHERE COALESCE(extractor_name, '') LIKE '%:%' ORDER BY id",
    )


def file_list_rows(env) -> list[tuple]:
    return evidence_rows(
        env, "SELECT partition_index, file_path FROM file_list ORDER BY partition_index, file_path"
    )


def file_list_times(env) -> set[tuple]:
    """(has modified time, has accessed time) of the file list rows."""
    return set(evidence_rows(
        env, "SELECT modified_ts IS NOT NULL, accessed_ts IS NOT NULL FROM file_list"
    ))


def manifest_of(env) -> dict:
    return json.loads((env.output_dir / "manifest.json").read_text())


class Signals:
    """Record the signals of the tab that the main window listens to."""

    def __init__(self, tab: ExtractionTab) -> None:
        self.started: list[str] = []
        self.finished: list[tuple] = []
        self.data_changed = 0
        self.log: list[str] = []
        tab.extraction_started.connect(self.started.append)
        tab.extraction_finished.connect(lambda name, ok, message: self.finished.append((name, ok, message)))
        tab.data_changed.connect(self._on_data_changed)
        tab.log_message.connect(lambda _evidence_id, message: self.log.append(message))

    def _on_data_changed(self) -> None:
        self.data_changed += 1


# ---------------------------------------------------------------------------
# A successful run leaves the records of a run from the tab
# ---------------------------------------------------------------------------

def test_successful_run_writes_process_log_manifest_and_file_list(tab, env, fake_fls, three_partitions):
    signals = Signals(tab)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    # The fls error on the reserved partition does not make the run partial
    assert outcome == UnattendedRunOutcome("success", output_dir=env.output_dir)
    assert outcome.success is True and outcome.cancelled is False and outcome.error == ""
    assert outcome.partial is False

    # process_log: one finished row of the extraction
    assert process_log_rows(env) == [("extract:file_list", "file_list", 0, 1, 1)]
    (run_id,) = evidence_rows(env, "SELECT run_id FROM process_log WHERE extractor_name = 'file_list'")[0]
    calls = fls_rows(env)
    assert calls and {call[0] for call in calls} == {"file_list:fls"}
    assert {call[2] for call in calls} == {run_id}

    # The file list, with the partition numbers of the detection
    assert file_list_rows(env) == [
        (1, "/EFI/Boot/bootx64.efi"),
        (3, "/Users/a/Cookies"),
        (3, "/Users/a/History"),
    ]

    # manifest.json in the File List output folder
    manifest = manifest_of(env)
    assert manifest["source"] == "fls_generation"
    assert manifest["status"] == "ok"
    assert manifest["error"] is None
    assert manifest["total_files"] == 3
    assert manifest["tools"] == {"fls": {"path": str(fake_fls.path), "version": FAKE_FLS_VERSION}}
    assert manifest["partition_detection"]["method"] == "pytsk3"
    assert [(part["index"], part["listed"], part["entries"]) for part in manifest["partitions"]] == [
        (1, True, 1), (2, False, 0), (3, True, 2),
    ]
    reserved = manifest["partitions"][1]
    assert reserved["filesystem_readable"] is False
    assert reserved["reason"].startswith("pytsk3 could not open a file system on the partition; fls failed (")
    assert "Possible encryption detected" in reserved["reason"]
    assert len(manifest["fls_errors"]) == 2

    # The evidence log has the tool, every fls command and the partition without entries
    log = env.evidence_log.read_text()
    assert f"Using fls: {fake_fls.path} ({FAKE_FLS_VERSION})" in log
    assert log.count("Running fls (") == 6
    assert "Partition 2 (Microsoft reserved partition) has no entries in the file list" in log
    assert "Extraction started: run_id=" in log
    assert "Extraction completed: run_id=" in log

    # The tab reports the run as it reports a manual one
    assert signals.started == ["File List"]
    assert signals.finished == [("File List", True, "File List extraction completed successfully.")]
    assert signals.data_changed == 1
    assert "Starting extraction: File List (automatic)" in signals.log
    assert any(
        message.startswith("[file_list] Partition 2 (Microsoft reserved partition) has no entries")
        for message in signals.log
    )
    assert tab._active_workers == {}
    assert tab._stats_write_scopes == []


def test_unattended_and_manual_run_list_the_same_partitions(tab, env, qtbot, boxes, fake_fls, three_partitions):
    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)
    assert outcome.success is True
    unattended = manifest_of(env)
    rows_after_unattended = file_list_rows(env)
    calls_of_unattended = fake_fls.calls()

    information = boxes.allow_information()
    tab._run_extraction(tab.registry.get("file_list"))
    qtbot.waitUntil(lambda: len(information) == 1, timeout=TIMEOUT_MS)
    qtbot.waitUntil(lambda: not tab._active_workers, timeout=TIMEOUT_MS)
    manual = manifest_of(env)

    assert manual["run_id"] != unattended["run_id"]
    assert manual["status"] == unattended["status"] == "ok"

    def comparable(manifest):
        # entries_added differs: the second run adds no row that is already there
        return [
            {key: value for key, value in part.items() if key != "entries_added"}
            for part in manifest["partitions"]
        ]

    assert comparable(manual) == comparable(unattended)
    assert [part["index"] for part in manual["partitions"]] == [1, 2, 3]
    assert manual["tools"] == unattended["tools"]
    assert manual["partition_detection"] == unattended["partition_detection"]
    assert manual["fls_errors"] == unattended["fls_errors"]

    # fls ran with the same commands, and the rows are unchanged
    assert fake_fls.calls() == calls_of_unattended * 2
    assert file_list_rows(env) == rows_after_unattended

    # Both runs have their process_log row
    assert process_log_rows(env) == [
        ("extract:file_list", "file_list", 0, 1, 1),
        ("extract:file_list", "file_list", 0, 1, 1),
    ]


# ---------------------------------------------------------------------------
# A failed generation
# ---------------------------------------------------------------------------

def test_failed_generation_returns_the_error_and_is_recorded(tab, env, fake_fls, monkeypatch):
    monkeypatch.setattr(
        generator_module, "list_ewf_partitions",
        lambda ewf_paths: [partition(1, EFI), partition(2, WINDOWS, readable=False)],
    )
    fake_fls.set_failure(EFI, stderr="Cannot determine file system type")
    fake_fls.set_failure(WINDOWS, stderr="Possible encryption detected")
    signals = Signals(tab)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome.status == "failed"
    assert outcome.success is False and outcome.cancelled is False
    assert outcome.error.startswith(f"Generation failed\n{NO_PARTITION_LISTED}")
    assert "Partition 1: fls failed (allocated pass: exit code 1: Cannot determine file system type" in outcome.error
    assert "Partition 2: pytsk3 could not open a file system on the partition" in outcome.error

    assert process_log_rows(env) == [("extract:file_list", "file_list", 1, 1, 1)]
    assert file_list_rows(env) == []
    manifest = manifest_of(env)
    assert manifest["status"] == "error"
    assert manifest["error"].startswith(NO_PARTITION_LISTED)
    assert [part["listed"] for part in manifest["partitions"]] == [False, False]

    log = env.evidence_log.read_text()
    assert "Generation failed" in log
    assert NO_PARTITION_LISTED in log

    assert signals.finished == [("File List", False, "File List extraction failed.")]
    assert signals.data_changed == 0
    assert tab._active_workers == {}


def test_failing_partition_detection_is_reported(tab, env, fake_fls, monkeypatch):
    def failing_detection(ewf_paths):
        raise OSError("unable to open image")

    monkeypatch.setattr(generator_module, "list_ewf_partitions", failing_detection)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome.status == "failed"
    assert outcome.error == (
        "Generation failed\nPartition detection failed (OSError: unable to open image)"
    )
    assert process_log_rows(env) == [("extract:file_list", "file_list", 1, 1, 1)]
    assert fake_fls.calls() == []


def test_missing_fls_at_run_time_returns_the_sleuthkit_error(tab, env, monkeypatch):
    for module in (extractor_module, generator_module):
        monkeypatch.setattr(module, "get_sleuthkit_bin", lambda name: None)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome.status == "failed"
    assert outcome.error.startswith("SleuthKit (fls) is required\n")
    assert process_log_rows(env) == [("extract:file_list", "file_list", 1, 1, 1)]
    assert not (env.output_dir / "manifest.json").exists()


def test_exception_in_the_extractor_returns_its_first_line(tab, env, monkeypatch):
    extractor = tab.registry.get("file_list")

    def raising(evidence_fs, output_dir, config, callbacks):
        raise RuntimeError("boom in the extractor")

    monkeypatch.setattr(extractor, "run_extraction", raising)
    signals = Signals(tab)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome == UnattendedRunOutcome("failed", "RuntimeError: boom in the extractor")
    assert process_log_rows(env) == [("extract:file_list", "file_list", 1, 1, 1)]
    # Reported once, although the worker emits an error and a result
    assert signals.finished == [("File List", False, "File List extraction failed.")]
    assert tab._active_workers == {}


# ---------------------------------------------------------------------------
# What cannot start
# ---------------------------------------------------------------------------

def test_unknown_extractor_is_not_started(tab, env):
    outcome = tab.run_extractor_unattended("no_such_extractor", **PROGRESS)

    assert outcome.status == "failed"
    assert "no_such_extractor" in outcome.error
    assert process_log_rows(env) == []


@pytest.mark.parametrize("missing", ["case", "evidence"])
def test_missing_case_context_is_not_started(tab, env, missing, three_partitions):
    if missing == "case":
        tab.current_case = None
    else:
        tab.current_evidence = None

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome == UnattendedRunOutcome("failed", "No case or evidence is loaded.")
    assert process_log_rows(env) == []
    assert not env.output_dir.exists()


def test_evidence_that_cannot_be_opened_is_reported_with_the_reason(tab, env, monkeypatch, three_partitions):
    tab.evidence_fs = None
    mounts = []

    def failing_mount():
        mounts.append(1)
        return None, "Failed to mount E01 image.E01: no partition table"

    monkeypatch.setattr(tab, "_mount_evidence_filesystem", failing_mount)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert mounts == [1]
    assert outcome == UnattendedRunOutcome(
        "failed",
        "The evidence could not be opened.\nFailed to mount E01 image.E01: no partition table",
    )
    assert tab.evidence_fs is None
    # The run that was asked for has its row, an error (issue #168)
    assert process_log_rows(env) == [("extract:file_list", "file_list", 1, 1, 1)]


def test_evidence_is_mounted_on_demand_and_kept(tab, env, monkeypatch, three_partitions):
    tab.evidence_fs = None
    mounted = fake_ewf_fs()
    monkeypatch.setattr(tab, "_mount_evidence_filesystem", lambda: (mounted, "Mounted E01: image.E01"))

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome.success is True
    assert tab.evidence_fs is mounted
    assert len(file_list_rows(env)) == 3


@pytest.fixture
def folder_evidence(tab, tmp_path, monkeypatch):
    """The tab's evidence is a folder; SleuthKit is not installed."""
    folder = tmp_path / "folder_evidence"
    for rel_path in ("Users/a/History", "Users/a/Cookies", "notes.txt"):
        path = folder / rel_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"content")
    for module in (extractor_module, generator_module):
        monkeypatch.setattr(module, "get_sleuthkit_bin", lambda name: None)
    tab.evidence_fs = MountedFS(folder)
    return folder


def test_directory_evidence_is_listed_by_a_folder_walk(tab, env, folder_evidence):
    signals = Signals(tab)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome == UnattendedRunOutcome("success", output_dir=env.output_dir)
    assert file_list_rows(env) == [
        (-1, "/Users/a/Cookies"), (-1, "/Users/a/History"), (-1, "/notes.txt"),
    ]
    assert process_log_rows(env) == [("extract:file_list", "file_list", 0, 1, 1)]
    manifest = manifest_of(env)
    assert manifest["source"] == "folder_walk"
    assert manifest["status"] == "ok"
    assert manifest["folder"] == str(folder_evidence)
    assert manifest["file_times"] == "not_stored"
    evidence_log = env.evidence_log.read_text()
    assert "Walking the evidence folder (no link is followed)" in evidence_log
    assert signals.finished == [("File List", True, "File List extraction completed successfully.")]


@pytest.mark.skipif(hasattr(os, "geteuid") and os.geteuid() == 0, reason="root reads every folder")
def test_unreadable_folder_in_directory_evidence_returns_partial(tab, env, folder_evidence):
    locked = folder_evidence / "locked"
    locked.mkdir()
    locked.chmod(0)
    try:
        outcome = tab.run_extractor_unattended("file_list", **PROGRESS)
    finally:
        locked.chmod(0o755)

    assert outcome == UnattendedRunOutcome("partial", output_dir=env.output_dir)
    assert manifest_of(env)["incomplete_kinds"] == ["unreadable"]
    assert len(file_list_rows(env)) == 3
    assert "The file list is incomplete, entries can be missing: 1 folder or entry could not be read (locked" in (
        env.evidence_log.read_text()
    )


def test_existing_output_is_never_deleted(tab, env, monkeypatch, three_partitions):
    extractor = tab.registry.get("file_list")
    env.output_dir.mkdir(parents=True)
    kept = env.output_dir / "kept.txt"
    kept.write_text("from an earlier run")
    monkeypatch.setattr(extractor, "has_existing_output", lambda output_dir: True)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome.status == "failed"
    assert "has output from an earlier run" in outcome.error
    assert kept.read_text() == "from an earlier run"
    assert process_log_rows(env) == []
    assert tab._active_workers == {}


@pytest.mark.parametrize("status", ["error", "cancelled"])
def test_output_of_error_run_is_deleted_first(tab, env, three_partitions, status):
    """Output of a run that ended with error or cancelled is not reused (#96)."""
    env.output_dir.mkdir(parents=True)
    (env.output_dir / "manifest.json").write_text(json.dumps({"status": status}))
    (env.output_dir / "leftover.txt").write_text("from the earlier run")

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome.status == "success"
    assert not (env.output_dir / "leftover.txt").exists()
    assert manifest_of(env)["status"] == "ok"
    assert f"Output of the last run was not reused (status: {status})" in env.evidence_log.read_text()


def test_extractor_that_is_already_running_is_not_started_again(tab, env, three_partitions):
    running = object()
    tab._active_workers["file_list"] = running
    try:
        outcome = tab.run_extractor_unattended("file_list", **PROGRESS)
    finally:
        tab._active_workers.pop("file_list")

    assert outcome == UnattendedRunOutcome("failed", "File List is already running.")
    assert process_log_rows(env) == []


# ---------------------------------------------------------------------------
# Cancel
# ---------------------------------------------------------------------------

def test_cancel_returns_at_once_and_the_worker_is_cleaned_up(
    tab, env, qtbot, fake_fls, three_partitions, monkeypatch
):
    fake_fls.set_delay(0.3)
    monkeypatch.setattr(QProgressDialog, "wasCanceled", lambda self: True)
    signals = Signals(tab)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome == UnattendedRunOutcome("cancelled")
    assert outcome.cancelled is True and outcome.success is False
    assert "[file_list] Automatic run cancelled by the user" in signals.log

    # The worker stops at its next cancellation check and is cleaned up
    qtbot.waitUntil(lambda: not tab._active_workers, timeout=TIMEOUT_MS)
    qtbot.waitUntil(lambda: len(signals.finished) == 1, timeout=TIMEOUT_MS)
    assert signals.finished == [("File List", False, "File List extraction stopped after Cancel.")]
    assert signals.data_changed == 0
    assert tab._stats_write_scopes == []

    # Not every partition was listed; the manifest says how far the run got
    assert len(fake_fls.calls()) < 6
    manifest = json.loads((env.output_dir / "manifest.json").read_text())
    assert manifest["status"] == "cancelled"
    assert [part["index"] for part in manifest["partitions"]] == [1, 2, 3]
    assert not all(part["completed"] for part in manifest["partitions"])
    assert process_log_rows(env) == [("extract:file_list", "file_list", 1, 1, 1)]
    evidence_log = env.evidence_log.read_text()
    assert "Generation cancelled by user" in evidence_log
    # That the run was automatic and that it was cancelled is kept in the case
    assert "Automatic run started (not started by the user)" in evidence_log
    assert "Automatic run cancelled by the user" in evidence_log


# ---------------------------------------------------------------------------
# A partial generation and the status row (issue #105)
# ---------------------------------------------------------------------------

@pytest.fixture
def shown_tab(tab, qtbot):
    """The tab, shown (status rows are built only for a shown tab); hidden again after the test."""
    tab.show()
    qtbot.waitExposed(tab)
    yield tab
    tab.hide()
    qtbot.wait(50)  # let deferred deletions of replaced rows run


def status_row_text(tab) -> str:
    from PySide6.QtWidgets import QLabel

    row = tab._status_rows.get("file_list")
    assert row is not None, "the File List card has no status row"
    if row.is_loading():  # the entries are counted in the background
        return ""
    return "\n".join(label.text() for label in row.findChildren(QLabel))


def test_fls_error_on_a_readable_partition_returns_partial(tab, env, fake_fls, three_partitions):
    fake_fls.set_failure(WINDOWS, stderr="Cannot read block 42")
    signals = Signals(tab)

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)

    assert outcome == UnattendedRunOutcome("partial", output_dir=env.output_dir)
    assert outcome.success is True and outcome.partial is True and outcome.cancelled is False

    manifest = manifest_of(env)
    assert manifest["status"] == "partial"
    assert manifest["incomplete_partitions"] == [3]
    assert file_list_rows(env) == [(1, "/EFI/Boot/bootx64.efi")]
    # The run ended: exit code 0, like any other extractor that ends partial
    assert process_log_rows(env) == [("extract:file_list", "file_list", 0, 1, 1)]

    log = env.evidence_log.read_text()
    assert "The file list is incomplete, entries can be missing: fls failed on partition 3" in log
    assert "Cannot read block 42" in log
    assert signals.finished == [("File List", True, "File List extraction completed successfully.")]


def test_status_row_shows_the_partitions_and_follows_the_runs(
    shown_tab, env, qtbot, fake_fls, three_partitions
):
    tab = shown_tab
    # Before a run: the row is there, without a partition line
    qtbot.waitUntil(lambda: "Database: No entries" in status_row_text(tab), timeout=TIMEOUT_MS)
    text = status_row_text(tab)
    assert "Partitions:" not in text

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)
    assert outcome.status == "success"
    qtbot.waitUntil(lambda: "Database: 3 entries" in status_row_text(tab), timeout=TIMEOUT_MS)
    text = status_row_text(tab)
    assert "Partitions: 2 of 3 partitions listed; not listed: 2 (Microsoft reserved partition)" in text
    assert "Last generation:" not in text

    fake_fls.set_failure(WINDOWS, stderr="Cannot read block 42")
    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)
    assert outcome.status == "partial"
    qtbot.waitUntil(lambda: "Last generation: partial" in status_row_text(tab), timeout=TIMEOUT_MS)
    text = status_row_text(tab)
    # The entries of partition 3 from the first run are still in the file list
    assert "Partitions: 2 of 3 partitions listed" in text
    assert (
        "Last generation: partial - fls failed on partition 3 (Basic data partition): "
        "allocated pass, exit code 1: "
        "Cannot read block 42; deleted pass, exit code 1: Cannot read block 42"
    ) in text


def test_status_row_of_directory_evidence(shown_tab, env, qtbot, folder_evidence):
    from core.database import set_folder_evidence_options

    tab = shown_tab
    # Before the folder is known as such: the row of an image
    qtbot.waitUntil(lambda: "Database: No entries" in status_row_text(tab), timeout=TIMEOUT_MS)
    assert "folder walk" not in status_row_text(tab)

    conn = env.ctx.manager.get_evidence_conn(env.ctx.evidence_id, env.ctx.evidence_label)
    set_folder_evidence_options(
        conn, env.ctx.evidence_id,
        store_file_times=True, writable_when_added=True, recorded_at_utc="2026-12-05T10:00:00Z",
    )
    (folder_evidence / "link").symlink_to(folder_evidence / "notes.txt")

    outcome = tab.run_extractor_unattended("file_list", **PROGRESS)
    assert outcome.status == "success"
    qtbot.waitUntil(lambda: "Database: 3 entries" in status_row_text(tab), timeout=TIMEOUT_MS)
    text = status_row_text(tab)
    assert "Generated by: folder walk (directory evidence; no deleted files, no inodes)" in text
    # The folder could be written to when it was added: no accessed time
    assert (
        "File times: stored, without the accessed time (given as the original times when the "
        "folder was added; the accessed time is stored only for a folder on a read-only file system)"
    ) in text
    assert "Last walk: 1 link was not followed" in text
    assert "SleuthKit" not in text
    assert "Partitions:" not in text
    assert "Last generation:" not in text
    assert file_list_times(env) == {(1, 0)}


def test_status_row_of_directory_evidence_on_a_read_only_file_system(
    shown_tab, env, qtbot, folder_evidence, monkeypatch
):
    from core.database import set_folder_evidence_options

    tab = shown_tab
    conn = env.ctx.manager.get_evidence_conn(env.ctx.evidence_id, env.ctx.evidence_label)
    set_folder_evidence_options(
        conn, env.ctx.evidence_id,
        store_file_times=True, writable_when_added=False, recorded_at_utc="2026-12-05T10:00:00Z",
    )
    monkeypatch.setattr(MountedFS, "on_read_only_file_system", lambda self: True)

    assert tab.run_extractor_unattended("file_list", **PROGRESS).status == "success"
    qtbot.waitUntil(lambda: "Database: 3 entries" in status_row_text(tab), timeout=TIMEOUT_MS)
    text = status_row_text(tab)
    assert "File times: stored (given as the original times when the folder was added)" in text
    assert "without the accessed time" not in text
    assert file_list_times(env) == {(1, 1)}


def test_status_row_of_directory_evidence_without_times(shown_tab, env, qtbot, folder_evidence):
    tab = shown_tab

    assert tab.run_extractor_unattended("file_list", **PROGRESS).status == "success"
    qtbot.waitUntil(lambda: "Database: 3 entries" in status_row_text(tab), timeout=TIMEOUT_MS)
    text = status_row_text(tab)
    assert "Generated by: folder walk" in text
    assert "File times: not stored" in text
    assert "Last walk:" not in text
    assert file_list_times(env) == {(0, 0)}


def test_status_row_is_plain_text(shown_tab, env, qtbot, fake_fls, monkeypatch):
    from PySide6.QtCore import Qt
    from PySide6.QtWidgets import QLabel

    monkeypatch.setattr(
        generator_module, "list_ewf_partitions",
        lambda ewf_paths: [partition(1, EFI, "<b>EFI</b>"), partition(2, WINDOWS, "<i>Data</i>")],
    )
    fake_fls.set_listing(EFI, allocated=["/EFI/Boot/bootx64.efi"])
    fake_fls.set_failure(WINDOWS, stderr="<u>bad</u>")
    tab = shown_tab

    assert tab.run_extractor_unattended("file_list", **PROGRESS).status == "partial"
    qtbot.waitUntil(lambda: "Last generation: partial" in status_row_text(tab), timeout=TIMEOUT_MS)

    labels = tab._status_rows["file_list"].findChildren(QLabel)
    assert all(label.textFormat() == Qt.PlainText for label in labels)
    assert "<" not in status_row_text(tab)
