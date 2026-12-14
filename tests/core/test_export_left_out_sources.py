"""Export Case names every source it leaves out, and a failed copy of a source is an error (#171).

Each evidence of the case gets an entry in ``evidence_sources`` of
``export_manifest.json``: whether its source is in the package and, if not,
why. Both writers take the sources from ``plan_source_evidence``.
"""
from __future__ import annotations

import json
import os
import zipfile
from pathlib import Path

import pytest

import core.export as export_module
from core.export import (
    SOURCE_FOLDER,
    SOURCE_INCOMPLETE,
    SOURCE_NOT_FOUND,
    SOURCE_NOT_READABLE,
    SOURCE_NOT_SELECTED,
    ExportOptions,
    estimate_export_size,
    plan_source_evidence,
    source_entry_folder,
)

WRITERS = ["create_export_package", "create_export_package_cancellable"]


def _export(writer: str, case_dir: Path, dest: Path, options: ExportOptions, **kwargs):
    if writer == "create_export_package":
        return export_module.create_export_package(case_dir, dest, options, **kwargs)
    return export_module.create_export_package_cancellable(
        case_dir, dest, options, cancel_check=lambda: False, **kwargs
    )


def _manifest(dest: Path) -> dict:
    with zipfile.ZipFile(dest) as zipf:
        return json.loads(zipf.read("export_manifest.json"))


def _sources_by_label(dest: Path) -> dict:
    return {entry["label"]: entry for entry in _manifest(dest)["evidence_sources"]}


@pytest.fixture
def case(case_factory, tmp_path: Path):
    """A case with a reachable two-segment image, an image not found and a folder."""
    images = tmp_path / "images"
    images.mkdir()
    (images / "disk.E01").write_bytes(b"first segment" * 10)
    (images / "disk.E02").write_bytes(b"second segment" * 10)
    folder = tmp_path / "folder_evidence"
    folder.mkdir()
    (folder / "file.txt").write_text("in the folder", encoding="utf-8")
    missing = tmp_path / "detached_drive" / "gone.E01"

    ctx = case_factory(case_id="CASE-171", evidence_label="IMAGE", source_path=str(images / "disk.E01"))
    with ctx.case_conn:
        for label, path in (("MISSING", missing), ("FOLDER", folder)):
            ctx.case_conn.execute(
                "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (1, ?, ?, ?)",
                (label, str(path), "2026-12-09T00:00:00Z"),
            )
    ctx.case_conn.close()
    return ctx.case_dir, images, folder, missing


def test_the_plan_names_the_reason_of_each_source(case):
    case_dir, images, folder, missing = case

    plan = {source.label: source for source in plan_source_evidence(case_dir, ExportOptions(include_source_evidence=True))}

    assert plan["IMAGE"].included
    assert [path for path, _arcname, _category in plan["IMAGE"].files] == [images / "disk.E01", images / "disk.E02"]
    assert (plan["MISSING"].reason, plan["MISSING"].source_path) == (SOURCE_NOT_FOUND, str(missing))
    assert (plan["FOLDER"].reason, plan["FOLDER"].source_path) == (SOURCE_FOLDER, str(folder))
    assert plan["MISSING"].files == [] and plan["FOLDER"].files == []


@pytest.mark.parametrize("writer", WRITERS)
def test_the_package_lists_each_source_with_the_reason(case, tmp_path: Path, writer: str):
    case_dir, images, _folder, missing = case
    dest = tmp_path / "out" / "package.zip"

    result = _export(writer, case_dir, dest, ExportOptions(include_source_evidence=True))

    assert result.success is True, result.error_message
    with zipfile.ZipFile(dest) as zipf:
        names = zipf.namelist()
        assert zipf.read("evidence_sources/1_IMAGE/disk.E01") == (images / "disk.E01").read_bytes()
        assert zipf.read("evidence_sources/1_IMAGE/disk.E02") == (images / "disk.E02").read_bytes()
    assert [name for name in names if name.startswith("evidence_sources/")] == [
        "evidence_sources/1_IMAGE/disk.E01",
        "evidence_sources/1_IMAGE/disk.E02",
    ]
    sources = _sources_by_label(dest)
    assert sources["IMAGE"]["evidence_id"] == 1
    assert sources["IMAGE"]["included"] is True
    assert sources["IMAGE"]["reason"] is None
    assert sources["IMAGE"]["files"] == ["evidence_sources/1_IMAGE/disk.E01", "evidence_sources/1_IMAGE/disk.E02"]
    assert sources["MISSING"] == {
        "evidence_id": sources["MISSING"]["evidence_id"],
        "label": "MISSING",
        "source_path": str(missing),
        "included": False,
        "reason": SOURCE_NOT_FOUND,
        "files": [],
    }
    assert (sources["FOLDER"]["included"], sources["FOLDER"]["reason"]) == (False, SOURCE_FOLDER)
    # The summary of the dialog reads the plan from the result
    assert {source.label: source.reason for source in result.source_evidence} == {
        "IMAGE": None, "MISSING": SOURCE_NOT_FOUND, "FOLDER": SOURCE_FOLDER
    }


@pytest.mark.parametrize("writer", WRITERS)
def test_without_the_option_the_manifest_says_not_selected(case, tmp_path: Path, writer: str):
    case_dir, *_ = case
    dest = tmp_path / "out" / "package.zip"

    result = _export(writer, case_dir, dest, ExportOptions(include_source_evidence=False))

    assert result.success is True, result.error_message
    sources = _sources_by_label(dest)
    assert {label: (entry["included"], entry["reason"]) for label, entry in sources.items()} == {
        "IMAGE": (False, SOURCE_NOT_SELECTED),
        "MISSING": (False, SOURCE_NOT_SELECTED),
        "FOLDER": (False, SOURCE_NOT_SELECTED),
    }
    with zipfile.ZipFile(dest) as zipf:
        assert not any(name.startswith("evidence_sources/") for name in zipf.namelist())


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file without read permission")
def test_a_segment_without_read_permission_makes_the_source_not_readable(case):
    case_dir, images, *_ = case
    (images / "disk.E02").chmod(0)
    try:
        plan = {s.label: s for s in plan_source_evidence(case_dir, ExportOptions(include_source_evidence=True))}
    finally:
        (images / "disk.E02").chmod(0o644)

    assert (plan["IMAGE"].reason, plan["IMAGE"].files) == (SOURCE_NOT_READABLE, [])


@pytest.mark.parametrize("writer", WRITERS)
def test_a_segment_gone_after_the_check_ends_the_export_with_an_error(case, tmp_path: Path, writer: str):
    case_dir, images, *_ = case
    options = ExportOptions(include_source_evidence=True)
    plan = plan_source_evidence(case_dir, options)
    (images / "disk.E02").unlink()
    dest = tmp_path / "out" / "package.zip"

    result = _export(writer, case_dir, dest, options, source_plan=plan)

    assert result.success is False
    assert str(images / "disk.E02") in result.error_message
    assert not dest.exists()


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads a file without read permission")
@pytest.mark.parametrize("writer", WRITERS)
def test_a_segment_that_cannot_be_read_ends_the_export_with_an_error(case, tmp_path: Path, writer: str):
    case_dir, images, *_ = case
    options = ExportOptions(include_source_evidence=True)
    plan = plan_source_evidence(case_dir, options)
    (images / "disk.E02").chmod(0)
    dest = tmp_path / "out" / "package.zip"
    try:
        result = _export(writer, case_dir, dest, options, source_plan=plan)
    finally:
        (images / "disk.E02").chmod(0o644)

    assert result.success is False
    assert "Could not copy source evidence file" in result.error_message
    assert str(images / "disk.E02") in result.error_message
    assert not dest.exists()


def test_the_size_estimate_counts_every_segment(case):
    case_dir, images, *_ = case
    without = estimate_export_size(case_dir, ExportOptions(include_source_evidence=False))

    with_sources = estimate_export_size(case_dir, ExportOptions(include_source_evidence=True))

    segments = (images / "disk.E01").stat().st_size + (images / "disk.E02").stat().st_size
    assert with_sources - without == segments


def _add_evidence(case_dir: Path, label: str, source_path: str) -> None:
    import sqlite3

    conn = sqlite3.connect(case_dir / "test_surfsifter.sqlite")
    with conn:
        conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (1, ?, ?, ?)",
            (label, source_path, "2026-12-09T00:00:00Z"),
        )
    conn.close()


@pytest.mark.parametrize("writer", WRITERS)
def test_an_image_with_a_missing_segment_is_left_out_as_incomplete(case, tmp_path: Path, writer: str):
    case_dir, images, *_ = case
    (images / "gap.E01").write_bytes(b"first")
    (images / "gap.E03").write_bytes(b"third")
    _add_evidence(case_dir, "GAP", str(images / "gap.E01"))
    options = ExportOptions(include_source_evidence=True)

    plan = {source.label: source for source in plan_source_evidence(case_dir, options)}
    assert (plan["GAP"].reason, plan["GAP"].files) == (SOURCE_INCOMPLETE, [])
    assert plan["GAP"].reason_text == "incomplete (a segment of the image is missing)"

    dest = tmp_path / "out" / "package.zip"
    result = _export(writer, case_dir, dest, options)

    assert result.success is True, result.error_message
    with zipfile.ZipFile(dest) as zipf:
        gap_folder = source_entry_folder(plan["GAP"].evidence_id, "GAP") + "/"
        assert not any(name.startswith(gap_folder) for name in zipf.namelist())
    entry = _sources_by_label(dest)["GAP"]
    assert (entry["included"], entry["reason"], entry["files"]) == (False, SOURCE_INCOMPLETE, [])


def test_a_complete_image_beside_a_file_with_a_letter_extension_is_included(case):
    case_dir, images, *_ = case
    (images / "disk.exe").write_bytes(b"not a segment, but taken with the image")
    (images / "disk.sha256").write_bytes(b"hash")

    plan = {s.label: s for s in plan_source_evidence(case_dir, ExportOptions(include_source_evidence=True))}

    assert plan["IMAGE"].included
    assert {path.name for path, _arcname, _category in plan["IMAGE"].files} >= {"disk.E01", "disk.E02"}


@pytest.mark.parametrize("empty", ["", "   "])
def test_an_empty_source_path_is_not_found(case, monkeypatch, empty: str):
    case_dir, *_ = case
    _add_evidence(case_dir, "EMPTY", empty)
    monkeypatch.chdir(case_dir)  # the working directory is a folder; it must not be looked at

    plan = {s.label: s for s in plan_source_evidence(case_dir, ExportOptions(include_source_evidence=True))}

    assert (plan["EMPTY"].reason, plan["EMPTY"].source_path, plan["EMPTY"].files) == (SOURCE_NOT_FOUND, empty, [])
