"""A partition that the file list gives for a file cannot be read (issue #111).

Every registered extractor that uses the file list helpers is run on an EWF
image whose file list gives its files on partition 2; partition 1 is the
open one. Both partitions hold files at the same paths.

- Partition 2 cannot be opened (``open_ewf_partition`` raises
  ``RuntimeError`` for a partition that is not readable, ``ValueError`` for a
  partition number that the image does not have), or opening it gives another
  filesystem (``PyEwfTskFS`` falls back to a filesystem at offset 0 and then
  reports partition 0). The run must not raise, must write one
  ``manifest.json`` with status ``partial``, a note and the files under
  ``skipped_files``, and must finish its statistics run with ``partial``.
  Nothing may be read from any other filesystem: a file with the same path
  there would be recorded for a partition it was not read from.
- Partition 2 opens: the files are read from it and nothing is skipped
  (runs in which every partition opens are unchanged).
- A file that the file list gives is missing on its partition: the copy fails,
  and the run must not end ``ok`` (rule of #90).

The extractors are found by their source (see
``tests/fixtures/file_list_discovery.py``), so a new extractor that uses the
helpers is covered without a change here.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from core.statistics_collector import StatisticsCollector
from tests.fixtures.browser_search_limit import LIMITABLE, search_only
from tests.fixtures.file_list_discovery import (
    ARTIFACT_PATHS,
    EWF_PATHS,
    OWN_CONNECTION,
    PARTITION_HELPERS_ONLY,
    PartitionFS,
    add_to_file_list,
    file_list_extractor_names,
    mock_callbacks,
    write_file,
)

LISTED_PARTITION = 2

EXTRACTORS = [name for name in file_list_extractor_names() if name not in OWN_CONNECTION]


def _raise_runtime_error(roots, ewf_paths, partition_index):  # noqa: ARG001
    raise RuntimeError(f"Cannot open filesystem of partition {partition_index}")


def _raise_value_error(roots, ewf_paths, partition_index):  # noqa: ARG001
    raise ValueError(f"Partition index {partition_index} out of range")


def _open_as_partition_0(roots, ewf_paths, partition_index):  # noqa: ARG001
    """``PyEwfTskFS`` found a filesystem at offset 0: the open partition's files."""
    return PartitionFS(roots[1], 0, ewf_paths)


UNREADABLE = {
    "cannot-open-runtime-error": _raise_runtime_error,
    "cannot-open-value-error": _raise_value_error,
    "opens-as-another-partition": _open_as_partition_0,
}


@pytest.fixture
def collector(monkeypatch):
    """Statistics collector that records the calls of the run."""
    recorder = Mock()
    monkeypatch.setattr(StatisticsCollector, "_instance", recorder)
    return recorder


@pytest.fixture
def roots(tmp_path):
    """Folders of partition 1 (the open one) and partition 2, with the same files."""
    result = {}
    for index in (1, LISTED_PARTITION):
        root = tmp_path / f"partition{index}"
        root.mkdir()
        for rel_path in ARTIFACT_PATHS:
            write_file(root, rel_path, f"partition {index}: {rel_path}".encode())
        result[index] = root
    return result


@pytest.fixture
def listed_on_partition_2(evidence_db, case_context):
    """The file list gives every artifact on partition 2."""
    for rel_path in ARTIFACT_PATHS:
        add_to_file_list(
            evidence_db, case_context.evidence_id, "/" + rel_path, LISTED_PARTITION,
            inode=None, import_source="fls",
        )
    return evidence_db


def _patch_open(monkeypatch, opener, roots):
    """Replace open_ewf_partition; returns the filesystems it handed out."""
    opened: list[PartitionFS] = []

    def fake_open_ewf_partition(ewf_paths, partition_index=-1):
        fs = opener(roots, ewf_paths, partition_index)
        opened.append(fs)
        return fs

    monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
    return opened


def _run(name, fs, conn, extractor_registry, case_context, tmp_path, monkeypatch):
    # The subject is the partition, not the browser coverage: the Chromium
    # files of ARTIFACT_PATHS are Chrome's (tests/fixtures/browser_search_limit.py)
    if name in LIMITABLE:
        search_only(monkeypatch, name, ("chrome",))
    output_dir = tmp_path / "output" / name
    output_dir.mkdir(parents=True)
    callbacks = mock_callbacks()
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": conn,
    }
    ok = extractor_registry.get(name).run_extraction(fs, output_dir, config, callbacks)
    return ok, output_dir, callbacks


def _one_manifest(name, output_dir) -> dict:
    manifests = sorted(output_dir.rglob("manifest.json"))
    assert len(manifests) == 1, f"{name}: expected one manifest.json, found {manifests}"
    return json.loads(manifests[0].read_text())


def _finish_status(collector):
    collector.finish_run.assert_called_once()
    finish = collector.finish_run.call_args
    return finish.kwargs.get("status", finish.args[2] if len(finish.args) > 2 else None)


def _nothing_read(fs) -> bool:
    return not (fs.read_paths or fs.walked_paths or fs.scanned_patterns)


def _normalized(path: str) -> str:
    return str(path).replace("\\", "/").strip("/")


def _is_listed_or_folder_of_listed(path: str) -> bool:
    path = _normalized(path)
    return any(listed == path or listed.startswith(path + "/") for listed in ARTIFACT_PATHS)


@pytest.mark.parametrize("scenario", UNREADABLE)
@pytest.mark.parametrize("name", EXTRACTORS)
def test_unreadable_listed_partition_is_skipped(
    name, scenario, extractor_registry, case_context, listed_on_partition_2, roots,
    tmp_path, monkeypatch, collector,
):
    opened = _patch_open(monkeypatch, UNREADABLE[scenario], roots)
    open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, output_dir, callbacks = _run(
        name, open_fs, listed_on_partition_2, extractor_registry, case_context, tmp_path,
        monkeypatch,
    )

    # The run ends, with a manifest: partial, a note, the files under skipped_files
    assert ok is not False
    callbacks.on_error.assert_not_called()
    manifest = _one_manifest(name, output_dir)
    assert manifest["status"] == "partial", manifest.get("notes")

    skipped = manifest.get("skipped_files") or []
    assert skipped, f"{name}: no skipped_files"
    assert {entry["partition_index"] for entry in skipped} == {LISTED_PARTITION}
    for entry in skipped:
        # A listed file, or the folder of listed files that the extractor copies
        assert _is_listed_or_folder_of_listed(entry["logical_path"]), entry
        assert entry["reason"]
    notes = [str(note) for note in manifest.get("notes") or []]
    assert any(
        note.startswith("Skipped ") and f"on partition {LISTED_PARTITION}:" in note
        for note in notes
    ), notes

    # Nothing was read: not from the open partition, not from a filesystem
    # that was opened for partition 2 but is another one
    assert _nothing_read(open_fs), (open_fs.read_paths, open_fs.walked_paths)
    for fs in opened:
        assert _nothing_read(fs), (fs.read_paths, fs.walked_paths)
        assert fs.closed, f"{name}: the filesystem opened for partition 2 was not closed"

    # No file is recorded for partition 2
    for entry in manifest.get("files") or []:
        if isinstance(entry, dict):
            assert entry.get("copy_status") not in ("ok", "success"), entry

    # The statistics run is finished, as partial
    if collector.start_run.called:
        assert _finish_status(collector) == "partial"


@pytest.mark.parametrize("name", EXTRACTORS)
def test_readable_listed_partition_is_read(
    name, extractor_registry, case_context, listed_on_partition_2, roots,
    tmp_path, monkeypatch, collector,
):
    """Partition 2 opens: its files are read, from it only, and nothing is skipped."""
    opened = _patch_open(
        monkeypatch,
        lambda roots, ewf_paths, index: PartitionFS(roots[index], index, ewf_paths),
        roots,
    )
    open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, output_dir, callbacks = _run(
        name, open_fs, listed_on_partition_2, extractor_registry, case_context, tmp_path,
        monkeypatch,
    )

    assert ok is not False
    callbacks.on_error.assert_not_called()
    manifest = _one_manifest(name, output_dir)
    assert manifest["status"] != "error", manifest.get("notes")
    assert not manifest.get("skipped_files"), manifest.get("skipped_files")

    assert _nothing_read(open_fs), (open_fs.read_paths, open_fs.walked_paths)
    assert opened, f"{name}: partition {LISTED_PARTITION} was not opened"
    assert {fs.partition_index for fs in opened} == {LISTED_PARTITION}
    assert any(fs.read_paths for fs in opened), f"{name}: nothing read from partition 2"
    assert all(fs.closed for fs in opened)

    if collector.start_run.called:
        assert _finish_status(collector) != "error"


@pytest.mark.parametrize("name", EXTRACTORS)
def test_listed_file_missing_on_its_partition_is_not_ok(
    name, extractor_registry, case_context, listed_on_partition_2, roots,
    tmp_path, monkeypatch, collector,
):
    """The file list gives files that partition 2 does not have: the copy fails."""
    empty_root = tmp_path / "empty-partition2"
    empty_root.mkdir()
    _patch_open(
        monkeypatch,
        lambda roots, ewf_paths, index: PartitionFS(empty_root, index, ewf_paths),
        roots,
    )
    open_fs = PartitionFS(roots[1], 1, EWF_PATHS)

    ok, output_dir, callbacks = _run(
        name, open_fs, listed_on_partition_2, extractor_registry, case_context, tmp_path,
        monkeypatch,
    )

    assert ok is not False
    manifest = _one_manifest(name, output_dir)
    assert manifest["status"] == "partial", manifest.get("notes")
    assert manifest.get("notes"), f"{name}: no note for the failed copies"
    assert _nothing_read(open_fs), (open_fs.read_paths, open_fs.walked_paths)

    if collector.start_run.called:
        assert _finish_status(collector) == "partial"


def test_every_extractor_is_covered(extractor_registry_names):
    """The tests run the extractors found by the source scan; they exist."""
    assert EXTRACTORS
    assert set(EXTRACTORS) <= set(extractor_registry_names)
    # Extractors left out here have their own tests for #111
    for test_file in (*OWN_CONNECTION.values(), *PARTITION_HELPERS_ONLY.values()):
        assert (Path(__file__).resolve().parents[2] / test_file).exists()
    assert not set(PARTITION_HELPERS_ONLY) & set(EXTRACTORS)
    assert set(PARTITION_HELPERS_ONLY) <= set(extractor_registry_names)
