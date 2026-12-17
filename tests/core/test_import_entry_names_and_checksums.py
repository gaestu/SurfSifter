"""Import Case checks every file and the entry names of a package (#205).

- A package with an entry name twice (in the ZIP file or in the manifest), or
  with two names that differ only in case, is refused before anything is
  written: by the validation and by the import itself.
- Every file that is imported is compared with its SHA-256 of the manifest:
  by the validation (in chunks, no sample) and by the import while it
  extracts the file. A mismatch names the file; a case that is there stays.
- Export Case refuses names that differ only in case, as it refuses a name
  twice (#186).
- Entries under ``evidence_sources/`` (image files of a package written
  before #196) are not imported: only their presence is checked.
"""
from __future__ import annotations

import hashlib
import json
import struct
import unicodedata
import warnings
import zipfile
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple

import pytest

import core.export as export_module
from core.export import ExportOptions
from core.import_case import (
    CollisionStrategy,
    ImportOptions,
    check_package_entry_names,
    import_case,
    validate_export_package,
)

MANIFEST = "export_manifest.json"
WRITERS = ["create_export_package", "create_export_package_cancellable"]
ARTIFACTS = ExportOptions(include_cached_artifacts=True)
PACKAGE_FILES = 50


def _export(writer: str, case_dir: Path, dest: Path, options: ExportOptions):
    if writer == "create_export_package":
        return export_module.create_export_package(case_dir, dest, options)
    return export_module.create_export_package_cancellable(case_dir, dest, options, cancel_check=lambda: False)


def _manifest(package: Path) -> dict:
    with zipfile.ZipFile(package) as zipf:
        return json.loads(zipf.read(MANIFEST))


def _entry(name: str, data: bytes, category: str = "artifact") -> dict:
    return {"rel_path": name, "size_bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
            "category": category}


def _rewrite(
    package: Path,
    dest: Path,
    *,
    entries: Optional[Callable[[List[Tuple[str, bytes]]], List[Tuple[str, bytes]]]] = None,
    manifest: Optional[Callable[[dict], None]] = None,
    compression: int = zipfile.ZIP_DEFLATED,
) -> Path:
    """Write ``package`` again as ``dest``, with changed entries and manifest.

    ``entries`` gets the (name, data) of every entry but the manifest and
    returns the entries to write; ``manifest`` changes the manifest in place.
    Without ``manifest`` the manifest of the original is written as it was.
    """
    with zipfile.ZipFile(package) as old:
        files = [(name, old.read(name)) for name in old.namelist() if name != MANIFEST]
        manifest_data = json.loads(old.read(MANIFEST))
    if entries is not None:
        files = entries(files)
    if manifest is not None:
        manifest(manifest_data)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)  # zipfile warns of a duplicate name
        with zipfile.ZipFile(dest, "w", compression) as new:
            for name, data in files:
                new.writestr(name, data)
            new.writestr(MANIFEST, json.dumps(manifest_data, indent=2, sort_keys=True))
    return dest


def _tree(folder: Path) -> Dict[str, bytes]:
    if not folder.exists():
        return {}
    return {
        path.relative_to(folder).as_posix(): (path.read_bytes() if path.is_file() else b"<dir>")
        for path in sorted(folder.rglob("*"))
    }


@pytest.fixture
def package(case_factory, tmp_path: Path) -> Path:
    """A package of 50 files exported from a case: the case database and artifacts."""
    ctx = case_factory(case_id="CASE-205", evidence_label="EVID", source_path="/test/path")
    ctx.case_conn.close()
    folder = ctx.case_dir / "evidences" / "evid" / "cache"
    folder.mkdir(parents=True)
    for index in range(PACKAGE_FILES - 1):
        (folder / f"f_{index:04d}").write_bytes(f"cache entry {index:d} ".encode() * (50 + index))
    dest = tmp_path / "out" / "package.zip"
    result = export_module.create_export_package(ctx.case_dir, dest, ARTIFACTS)
    assert result.success is True, result.error_message
    assert len(_manifest(dest)["file_list"]) == PACKAGE_FILES
    return dest


def _assert_refused(package: Path, tmp_path: Path, *names: str) -> None:
    """The validation and the import refuse the package, name ``names``, write nothing."""
    validation = validate_export_package(package)
    assert validation.valid is False
    for name in names:
        assert name in validation.error_message

    cases = tmp_path / "cases_not_there"
    imported = import_case(package, cases, ImportOptions())
    assert imported.success is False
    assert imported.error_message.startswith("Import failed: ")
    for name in names:
        assert name in imported.error_message
    assert not cases.exists(), "the cases folder was created"


# ===== An entry name twice =====


def _a_name_twice_in_the_zip(files):
    name, data = files[3]
    return files + [(name, data + b" another file of the same name")]


def _the_manifest_twice_in_the_zip(files):
    return files + [(MANIFEST, b"{}")]


def _a_name_twice_in_the_manifest(manifest):
    manifest["file_list"].append(dict(manifest["file_list"][3]))


@pytest.mark.parametrize(
    "where, entries, manifest",
    [
        pytest.param("zip", _a_name_twice_in_the_zip, None, id="in the ZIP file"),
        pytest.param("manifest name", _the_manifest_twice_in_the_zip, None, id="the manifest in the ZIP file"),
        pytest.param("manifest", None, _a_name_twice_in_the_manifest, id="in the manifest"),
    ],
)
def test_an_entry_name_twice_is_refused_and_nothing_is_written(
    package: Path, tmp_path: Path, where: str, entries, manifest
):
    name = MANIFEST if where == "manifest name" else _manifest(package)["file_list"][3]["rel_path"]
    bad = _rewrite(package, tmp_path / "twice.zip", entries=entries, manifest=manifest)

    _assert_refused(bad, tmp_path, name)
    message = validate_export_package(bad).error_message
    assert ("twice in the ZIP file" in message) is (where != "manifest")
    assert ("the manifest lists twice" in message) is (where == "manifest")


def test_an_entry_name_twice_leaves_a_case_that_is_there_as_it_was(package: Path, tmp_path: Path):
    cases = tmp_path / "cases"
    assert import_case(package, cases, ImportOptions()).success is True
    before = _tree(cases)
    bad = _rewrite(package, tmp_path / "twice.zip", entries=_a_name_twice_in_the_zip)

    imported = import_case(
        bad, cases,
        ImportOptions(collision_strategy=CollisionStrategy.OVERWRITE, case_id_confirmation="CASE-205"),
    )

    assert imported.success is False
    assert _tree(cases) == before


# ===== Every file is compared with its checksum =====


def _old_sample(count: int) -> List[int]:
    """The indices of the manifest entries that the validation before #205 checked."""
    if count <= 10:
        return list(range(count))
    step = max(1, count // 10)
    return list(range(count))[::step][:10]


def _a_changed_byte(package: Path, dest: Path, rel_path: str) -> Path:
    """The package with one byte of ``rel_path`` changed and the manifest of the original."""
    def change(files):
        changed = []
        for name, data in files:
            if name == rel_path:
                data = bytes([data[0] ^ 0x01]) + data[1:]
            changed.append((name, data))
        return changed
    return _rewrite(package, dest, entries=change)


def test_a_changed_byte_in_a_file_the_old_sample_skipped_is_refused(package: Path, tmp_path: Path):
    file_list = _manifest(package)["file_list"]
    index = next(i for i in range(1, len(file_list)) if i not in _old_sample(len(file_list)))
    rel_path = file_list[index]["rel_path"]
    bad = _a_changed_byte(package, tmp_path / "changed.zip", rel_path)

    validation = validate_export_package(bad)
    cases = tmp_path / "cases"
    cases.mkdir()
    imported = import_case(bad, cases, ImportOptions())  # without the validation

    assert validation.valid is False
    assert validation.checksums_valid is False
    assert rel_path in validation.error_message
    assert imported.success is False
    assert rel_path in imported.error_message
    assert "SHA-256" in imported.error_message
    assert list(cases.iterdir()) == [], "the import left a folder behind"


def test_a_changed_byte_leaves_a_case_that_is_there_as_it_was(package: Path, tmp_path: Path):
    cases = tmp_path / "cases"
    assert import_case(package, cases, ImportOptions()).success is True
    before = _tree(cases)
    rel_path = _manifest(package)["file_list"][-1]["rel_path"]  # the last file: all others are written first
    bad = _a_changed_byte(package, tmp_path / "changed.zip", rel_path)

    imported = import_case(
        bad, cases,
        ImportOptions(collision_strategy=CollisionStrategy.OVERWRITE, case_id_confirmation="CASE-205"),
    )

    assert imported.success is False
    assert rel_path in imported.error_message
    assert imported.replaced_case_path is None
    assert _tree(cases) == before


def test_a_bad_crc_is_found_without_testzip(package: Path, tmp_path: Path):
    rel_path = _manifest(package)["file_list"][7]["rel_path"]
    stored = _rewrite(package, tmp_path / "stored.zip", compression=zipfile.ZIP_STORED)
    with zipfile.ZipFile(stored) as zipf:
        info = zipf.getinfo(rel_path)
        content = zipf.read(rel_path)
    raw = bytearray(stored.read_bytes())
    start = raw.index(content, info.header_offset)
    raw[start] ^= 0x01  # the data changes, its CRC-32 in the ZIP file does not
    bad = tmp_path / "bad_crc.zip"
    bad.write_bytes(bytes(raw))

    validation = validate_export_package(bad)

    assert validation.valid is False
    assert "corrupted" in validation.error_message and rel_path in validation.error_message
    cases = tmp_path / "cases"
    assert import_case(bad, cases, ImportOptions()).success is False
    assert _tree(cases) == {}


@pytest.mark.parametrize("damage", ["block type", 1, 2, 3])
def test_damaged_compressed_data_is_refused_with_the_name_of_the_file(package: Path, tmp_path: Path, damage):
    # The reserved block type 11 in the first deflate block header is a zlib
    # error ("invalid block type"); changed bytes at a quarter of the data
    # give a zlib error or a bad CRC-32, depending on what they hit. Each
    # names the file.
    with zipfile.ZipFile(package) as zipf:
        info = max((i for i in zipf.infolist() if i.filename != MANIFEST), key=lambda i: i.compress_size)
    assert info.compress_type == zipfile.ZIP_DEFLATED and info.compress_size > 64
    raw = bytearray(package.read_bytes())
    name_length, extra_length = struct.unpack_from("<HH", raw, info.header_offset + 26)
    data_start = info.header_offset + 30 + name_length + extra_length
    if damage == "block type":
        raw[data_start] |= 0x06
    else:
        position = data_start + info.compress_size * damage // 4
        raw[position:position + 4] = bytes(b ^ 0xA5 for b in raw[position:position + 4])
    bad = tmp_path / "damaged.zip"
    bad.write_bytes(bytes(raw))

    validation = validate_export_package(bad)
    cases = tmp_path / "cases"
    imported = import_case(bad, cases, ImportOptions())

    assert validation.valid is False
    assert info.filename in validation.error_message
    assert "corrupted" in validation.error_message
    if damage == "block type":
        assert "invalid block type" in validation.error_message
    assert imported.success is False
    assert info.filename in imported.error_message
    assert _tree(cases) == {}


def test_the_validation_reads_no_entry_into_memory_as_a_whole(package: Path, monkeypatch):
    original = zipfile.ZipFile.read

    def read(self, name, pwd=None):
        assert name == MANIFEST, f"{name} was read as a whole"
        return original(self, name, pwd)

    monkeypatch.setattr(zipfile.ZipFile, "read", read)

    validation = validate_export_package(package)

    assert validation.valid is True, validation.error_message


def test_a_package_without_faults_imports_as_before(package: Path, tmp_path: Path):
    validation = validate_export_package(package)
    imported = import_case(package, tmp_path / "cases", ImportOptions())

    assert validation.valid is True, validation.error_message
    assert validation.checksums_valid is True
    assert validation.warnings == []  # no "Checksums verified for n/m files (sampling)"
    assert imported.success is True, imported.error_message
    assert imported.imported_files == PACKAGE_FILES
    with zipfile.ZipFile(package) as zipf:
        for entry in _manifest(package)["file_list"]:
            if entry["rel_path"].endswith(".sqlite"):
                continue  # the import writes the provenance into the case database
            assert (imported.imported_path / entry["rel_path"]).read_bytes() == zipf.read(entry["rel_path"])


# ===== Names that differ only in case =====


@pytest.mark.parametrize("writer", WRITERS)
def test_names_that_differ_only_in_case_end_the_export_before_anything_is_written(
    case_factory, tmp_path: Path, writer: str
):
    ctx = case_factory(case_id="CASE-205", evidence_label="EVID", source_path="/test/path")
    ctx.case_conn.close()
    folder = ctx.case_dir / "evidences" / "evid"
    folder.mkdir(parents=True)
    (folder / "img.E01").write_bytes(b"one file")
    (folder / "img.e01").write_bytes(b"another file")
    if len(list(folder.iterdir())) != 2:
        pytest.skip("the file system of the temporary folder ignores case")
    dest = tmp_path / "out" / "package.zip"
    dest.parent.mkdir()
    dest.write_bytes(b"a file the investigator chose to replace")

    result = _export(writer, ctx.case_dir, dest, ARTIFACTS)

    assert result.success is False
    assert result.error_message.startswith(
        "Export failed: two files would get names that differ only in case in the package: "
    )
    assert "evidences/evid/img.E01" in result.error_message
    assert "evidences/evid/img.e01" in result.error_message
    assert result.error_message.endswith("No package was written.")
    assert dest.read_bytes() == b"a file the investigator chose to replace"


@pytest.mark.parametrize("writer", WRITERS)
def test_a_name_that_differs_from_the_manifest_only_in_case_ends_the_export(
    case_factory, tmp_path: Path, monkeypatch, writer: str
):
    ctx = case_factory(case_id="CASE-205", evidence_label="EVID", source_path="/test/path")
    ctx.case_conn.close()
    other = tmp_path / "other.json"
    other.write_bytes(b"{}")
    original = export_module._add_sqlite_with_companions

    def with_a_name_of_the_manifest(files_to_export, db_path, arcname, category):
        original(files_to_export, db_path, arcname, category)
        files_to_export.append((other, "Export_Manifest.JSON", category))

    monkeypatch.setattr(export_module, "_add_sqlite_with_companions", with_a_name_of_the_manifest)

    result = _export(writer, ctx.case_dir, tmp_path / "out" / "package.zip", ExportOptions())

    assert result.success is False
    assert "differ only in case" in result.error_message
    assert MANIFEST in result.error_message and "Export_Manifest.JSON" in result.error_message


NFC = unicodedata.normalize("NFC", "café.txt")
NFD = unicodedata.normalize("NFD", "café.txt")


@pytest.mark.parametrize("writer", WRITERS)
@pytest.mark.parametrize(
    "first, second, refused",
    [
        pytest.param(NFC, NFD, True, id="two Unicode forms of one name"),
        pytest.param("Straße.txt", "Strasse.txt", False, id="ß and ss"),
    ],
)
def test_names_are_compared_as_the_output_names_of_the_extractors(
    case_factory, tmp_path: Path, writer: str, first: str, second: str, refused: bool
):
    ctx = case_factory(case_id="CASE-205", evidence_label="EVID", source_path="/test/path")
    ctx.case_conn.close()
    folder = ctx.case_dir / "evidences" / "evid"
    folder.mkdir(parents=True)
    (folder / first).write_bytes(b"one file")
    (folder / second).write_bytes(b"another file")
    if len(list(folder.iterdir())) != 2:
        pytest.skip("the file system of the temporary folder takes the two names as one")
    dest = tmp_path / "out" / "package.zip"

    result = _export(writer, ctx.case_dir, dest, ARTIFACTS)

    if refused:
        assert result.success is False
        assert "differ only in case" in result.error_message
        return
    assert result.success is True, result.error_message
    assert validate_export_package(dest).valid is True
    imported = import_case(dest, tmp_path / "cases", ImportOptions())
    assert imported.success is True, imported.error_message
    assert (imported.imported_path / "evidences" / "evid" / first).read_bytes() == b"one file"
    assert (imported.imported_path / "evidences" / "evid" / second).read_bytes() == b"another file"


@pytest.mark.parametrize(
    "first, second, refused",
    [
        pytest.param(NFC, NFD, True, id="two Unicode forms of one name"),
        pytest.param("Straße.txt", "Strasse.txt", False, id="ß and ss"),
    ],
)
def test_names_of_a_package_are_compared_as_the_output_names_of_the_extractors(
    package: Path, tmp_path: Path, first: str, second: str, refused: bool
):
    added = [(f"evidences/evid/{first}", b"one file"), (f"evidences/evid/{second}", b"another file")]

    def add_to_manifest(manifest):
        manifest["file_list"].extend(_entry(name, data) for name, data in added)

    bad = _rewrite(package, tmp_path / "names.zip", entries=lambda files: files + added, manifest=add_to_manifest)

    if refused:
        _assert_refused(bad, tmp_path, *(name for name, _data in added))
        return
    assert validate_export_package(bad).valid is True
    assert import_case(bad, tmp_path / "cases", ImportOptions()).success is True


def _upper(name: str) -> str:
    folder, _, base = name.rpartition("/")
    return f"{folder}/{base.upper()}"


@pytest.mark.parametrize("part", ["file name", "folder"])
def test_a_package_with_names_that_differ_only_in_case_is_refused(package: Path, tmp_path: Path, part: str):
    entry = _manifest(package)["file_list"][5]
    name = entry["rel_path"]
    other = _upper(name) if part == "file name" else name.replace("evidences/", "Evidences/", 1)
    data = b"another file"

    def add(files):
        return files + [(other, data)]

    def add_to_manifest(manifest):
        manifest["file_list"].append(_entry(other, data))

    bad = _rewrite(package, tmp_path / "case.zip", entries=add, manifest=add_to_manifest)

    _assert_refused(bad, tmp_path, name, other)
    assert "differ only in case" in validate_export_package(bad).error_message


# ===== Image files of a package written before #196 =====


def test_image_files_of_an_old_package_are_only_checked_for_presence(package: Path, tmp_path: Path):
    images = [
        ("evidence_sources/DISK_disk.E01", b"first image " * 300),
        ("evidence_sources/DISK_disk.E01", b"second image of the same name " * 300),  # before #186
        ("evidence_sources/1_A/img.E01", b"image " * 300),
        ("evidence_sources/1_A/img.e01", b"other image " * 300),
        ("evidence_sources/2_B/damaged.dd", b"damaged image " * 300),
    ]

    def add(files):
        return files + images

    def add_to_manifest(manifest):
        for name, data in images:
            entry = _entry(name, data, "evidence")
            if name.endswith("damaged.dd"):
                entry["sha256"] = "0" * 64
            manifest["file_list"].append(entry)

    old = _rewrite(package, tmp_path / "old.zip", entries=add, manifest=add_to_manifest)

    validation = validate_export_package(old)
    imported = import_case(old, tmp_path / "cases", ImportOptions())

    assert validation.valid is True, validation.error_message
    assert imported.success is True, imported.error_message
    assert imported.skipped_source_files == len(images)
    assert imported.imported_files == PACKAGE_FILES
    assert not (imported.imported_path / "evidence_sources").exists()


def test_an_image_file_of_an_old_package_that_is_missing_is_refused(package: Path, tmp_path: Path):
    def add_to_manifest(manifest):
        manifest["file_list"].append(_entry("evidence_sources/DISK_disk.E01", b"not in the package", "evidence"))

    old = _rewrite(package, tmp_path / "old.zip", manifest=add_to_manifest)

    validation = validate_export_package(old)

    assert validation.valid is False
    assert "evidence_sources/DISK_disk.E01" in validation.error_message


# ===== The message =====


def test_the_message_names_the_entries_and_says_how_many_more():
    names = [f"cache/f_{index:02d}" for index in range(12)]

    message = check_package_entry_names(names + names, names)

    assert message is not None
    assert message.startswith("The package holds entry names that occur twice in the ZIP file: cache/f_00, ")
    assert "cache/f_09 and 2 more" in message
    assert "names that the manifest lists twice" not in message


def test_names_without_a_fault_give_no_message():
    names = ["a.sqlite", "cache/a", "cache/b", "Cache2/a", MANIFEST]

    assert check_package_entry_names(names, names[:-1]) is None
    assert check_package_entry_names(names + ["evidence_sources/x", "evidence_sources/X"], names) is None
