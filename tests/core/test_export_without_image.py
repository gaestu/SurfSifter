"""Export Case never holds the image of an evidence (#196).

The option Source evidence files is gone: a package is for archiving a case
and opening it again, and an image of 100 GB and more does not belong in it.
A package written before #196 can hold the image files under
``evidence_sources/`` (in the names of #186, ``evidence_sources/<evidence
id>_<label>/<file name>``, or earlier ``evidence_sources/<label>_<file
name>``); Import Case reads such a package and does not write these files
into the case.

Kept from #186: no entry name is written twice into a package, and a file
named ``.sqlite`` in an evidence folder is written once.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import zipfile
from pathlib import Path

import pytest

import core.export as export_module
from core.export import ExportOptions, estimate_export_size
from core.import_case import ImportOptions, import_case, is_source_file_entry, validate_export_package

WRITERS = ["create_export_package", "create_export_package_cancellable"]
EVERYTHING = ExportOptions(include_cached_artifacts=True, include_logs=True, include_reports=True)


def _export(writer: str, case_dir: Path, dest: Path, options: ExportOptions):
    if writer == "create_export_package":
        return export_module.create_export_package(case_dir, dest, options)
    return export_module.create_export_package_cancellable(case_dir, dest, options, cancel_check=lambda: False)


def _manifest(package: Path) -> dict:
    with zipfile.ZipFile(package) as zipf:
        return json.loads(zipf.read("export_manifest.json"))


def _add_evidence(case_dir: Path, label: str, source_path: str) -> int:
    conn = sqlite3.connect(case_dir / "test_surfsifter.sqlite")
    with conn:
        cursor = conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (1, ?, ?, ?)",
            (label, source_path, "2026-12-17T00:00:00Z"),
        )
    conn.close()
    return int(cursor.lastrowid)


@pytest.fixture
def case_with_images(case_factory, tmp_path: Path):
    """A case of an image of two segments (with a hash file beside it) and a raw image."""
    images = tmp_path / "images"
    images.mkdir()
    for name in ("disk.E01", "disk.E02", "disk.sha256", "raw.dd"):
        (images / name).write_bytes(f"content of {name}".encode() * 100)
    ctx = case_factory(case_id="CASE-196", evidence_label="DISK", source_path=str(images / "disk.E01"))
    ctx.case_conn.close()
    _add_evidence(ctx.case_dir, "RAW", str(images / "raw.dd"))
    (ctx.case_dir / "reports").mkdir(exist_ok=True)
    (ctx.case_dir / "reports" / "report.pdf").write_bytes(b"%PDF report")
    return ctx.case_dir, images


# ===== The export =====


def test_export_options_have_no_source_option():
    assert not hasattr(ExportOptions(), "include_source_evidence")
    with pytest.raises(TypeError):
        ExportOptions(include_source_evidence=True)  # type: ignore[call-arg]


@pytest.mark.parametrize("writer", WRITERS)
def test_the_package_never_holds_the_image(case_with_images, tmp_path: Path, writer: str):
    case_dir, images = case_with_images
    package = tmp_path / "out" / "package.zip"

    result = _export(writer, case_dir, package, EVERYTHING)

    assert result.success is True, result.error_message
    with zipfile.ZipFile(package) as zipf:
        names = zipf.namelist()
    image_names = {path.name for path in images.iterdir()}
    assert not [name for name in names if name.split("/")[-1] in image_names]
    assert not [name for name in names if name.startswith("evidence_sources")]
    manifest = _manifest(package)
    assert "evidence_sources" not in manifest
    assert {entry["category"] for entry in manifest["file_list"]} <= {"database", "artifact", "report", "log"}
    assert "reports/report.pdf" in names


def test_the_size_estimate_counts_no_image(case_with_images):
    case_dir, images = case_with_images

    before = estimate_export_size(case_dir, EVERYTHING)
    (images / "disk.E02").write_bytes(b"x" * 1_000_000)

    assert estimate_export_size(case_dir, EVERYTHING) == before


@pytest.mark.parametrize("writer", WRITERS)
def test_an_exported_case_imports_with_the_paths_of_its_images(case_with_images, tmp_path: Path, writer: str):
    case_dir, images = case_with_images
    package = tmp_path / "out" / "package.zip"
    assert _export(writer, case_dir, package, EVERYTHING).success is True

    imported = import_case(package, tmp_path / "cases", ImportOptions())

    assert imported.success is True, imported.error_message
    assert imported.skipped_source_files == 0
    conn = sqlite3.connect(imported.imported_path / "test_surfsifter.sqlite")
    try:
        paths = [row[0] for row in conn.execute("SELECT source_path FROM evidences ORDER BY id")]
    finally:
        conn.close()
    assert paths == [str(images / "disk.E01"), str(images / "raw.dd")]


# ===== Import of a package written before #196 =====


def _package_with_sources(plain: Path, dest: Path, files: dict) -> None:
    """Rewrite a package into one that holds image files, as versions before #196 wrote it.

    ``files``: entry name -> bytes; each gets a manifest entry of the
    category ``evidence``, as the export gave its source files.
    """
    manifest = _manifest(plain)
    with zipfile.ZipFile(plain) as old, zipfile.ZipFile(dest, "w", zipfile.ZIP_DEFLATED) as new:
        for name in old.namelist():
            if name != "export_manifest.json":
                new.writestr(name, old.read(name))
        for arcname, data in files.items():
            new.writestr(arcname, data)
            manifest["file_list"].append({
                "rel_path": arcname,
                "size_bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
                "category": "evidence",
            })
        manifest["evidence_sources"] = [{
            "evidence_id": 1, "label": "DISK", "source_path": "/images/disk.E01",
            "included": True, "reason": None, "files": list(files),
        }]
        manifest["total_size_bytes"] = sum(item["size_bytes"] for item in manifest["file_list"])
        new.writestr("export_manifest.json", json.dumps(manifest, indent=2, sort_keys=True))


@pytest.mark.parametrize(
    "names",
    [
        pytest.param(["evidence_sources/1_DISK/disk.E01", "evidence_sources/1_DISK/disk.E02",
                      "evidence_sources/2_RAW/raw.dd"], id="names of #186"),
        pytest.param(["evidence_sources/DISK_disk.E01", "evidence_sources/DISK_disk.E02",
                      "evidence_sources/RAW_raw.dd"], id="names before #186"),
    ],
)
def test_a_package_with_image_files_imports_without_them(case_with_images, tmp_path: Path, names: list):
    case_dir, _images = case_with_images
    plain = tmp_path / "out" / "plain.zip"
    assert export_module.create_export_package(case_dir, plain, EVERYTHING).success is True
    plain_entries = {entry["rel_path"]: entry for entry in _manifest(plain)["file_list"]}
    package = tmp_path / "out" / "old.zip"
    _package_with_sources(plain, package, {name: f"image {name}".encode() * 500 for name in names})

    validation = validate_export_package(package)
    imported = import_case(package, tmp_path / "cases", ImportOptions())

    assert validation.valid is True, validation.error_message
    assert imported.success is True, imported.error_message
    assert imported.skipped_source_files == len(names)
    assert imported.imported_files == len(plain_entries)
    assert imported.total_size_bytes == sum(entry["size_bytes"] for entry in plain_entries.values())
    assert not (imported.imported_path / "evidence_sources").exists()
    written = {
        path.relative_to(imported.imported_path).as_posix()
        for path in imported.imported_path.rglob("*") if path.is_file()
    }
    assert set(plain_entries) <= written
    assert not [name for name in written if name.startswith("evidence_sources")]
    with zipfile.ZipFile(plain) as zipf:
        for name in plain_entries:
            if name.endswith(".sqlite"):
                continue  # the import writes the provenance into the case database
            assert (imported.imported_path / name).read_bytes() == zipf.read(name)


@pytest.mark.parametrize(
    "rel_path, source",
    [
        ("evidence_sources/1_DISK/disk.E01", True),
        ("evidence_sources/DISK_disk.E01", True),
        ("evidence_sources", True),
        ("evidences/disk/evidence_sources/disk.E01", False),
        ("evidence_sources_x/disk.E01", False),
        ("reports/evidence_sources", False),
        ("test_surfsifter.sqlite", False),
    ],
)
def test_is_source_file_entry(rel_path: str, source: bool):
    assert is_source_file_entry(rel_path) is source


# ===== Entry names of the package (#186) =====


@pytest.mark.parametrize("writer", WRITERS)
@pytest.mark.parametrize("taken", ["a file of the case", "the manifest"])
def test_a_name_given_twice_ends_the_export_before_anything_is_written(
    case_factory, tmp_path: Path, monkeypatch, writer: str, taken: str
):
    ctx = case_factory(case_id="CASE-186", evidence_label="EVID", source_path="/test/path")
    ctx.case_conn.close()
    other = tmp_path / "other.sqlite"
    other.write_bytes(b"another file")
    name = {"a file of the case": "test_surfsifter.sqlite", "the manifest": "export_manifest.json"}[taken]
    original = export_module._add_sqlite_with_companions

    def with_a_second_name(files_to_export, db_path, arcname, category):
        original(files_to_export, db_path, arcname, category)
        if arcname == "test_surfsifter.sqlite":
            files_to_export.append((other, name, category))

    monkeypatch.setattr(export_module, "_add_sqlite_with_companions", with_a_second_name)
    dest = tmp_path / "out" / "package.zip"
    dest.parent.mkdir()
    dest.write_bytes(b"a file the investigator chose to replace")

    result = _export(writer, ctx.case_dir, dest, ExportOptions())

    assert result.success is False
    assert result.error_message.startswith("Export failed: two files would get the name ")
    assert name in result.error_message and str(other) in result.error_message
    assert result.error_message.endswith("No package was written.")
    # The ZIP file was not opened: the file at the destination is as it was
    assert dest.read_bytes() == b"a file the investigator chose to replace"


@pytest.mark.parametrize("writer", WRITERS)
def test_a_file_named_sqlite_in_an_evidence_folder_is_written_once(case_factory, tmp_path: Path, writer: str):
    # ".sqlite" has an empty suffix: the artifact loop took it again after the
    # database loop had taken it with rglob("*.sqlite")
    ctx = case_factory(case_id="CASE-186", evidence_label="EVID", source_path="/test/path")
    ctx.case_conn.close()
    folder = ctx.case_dir / "evidences" / "evid"
    (folder / "sub").mkdir(parents=True)
    files = {
        "evidences/evid/.sqlite": b"a file named .sqlite",
        "evidences/evid/sub/a.sqlite": b"a database in a subfolder",
        "evidences/evid/sub/notes.txt": b"an artifact",
    }
    for name, data in files.items():
        (ctx.case_dir / name).write_bytes(data)
    package = tmp_path / "out" / "package.zip"

    result = _export(writer, ctx.case_dir, package, ExportOptions(include_cached_artifacts=True))

    assert result.success is True, result.error_message
    with zipfile.ZipFile(package) as zipf:
        names = zipf.namelist()
        for name, data in files.items():
            assert names.count(name) == 1
            assert zipf.read(name) == data
    assert [entry["rel_path"] for entry in _manifest(package)["file_list"]].count("evidences/evid/.sqlite") == 1
