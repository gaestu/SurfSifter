"""Each evidence's source gets entry names of its own in an Export Case package (#186).

The source files of an evidence are written as
``evidence_sources/<evidence id>_<label>/<file name>``; the label is made one
usable folder name. Before, they were ``evidence_sources/<label>_<file name>``,
so two evidences could give one name. The writers refuse a list of files that
would give a name twice, and a package with the earlier names still imports.
A file named ``.sqlite`` in an evidence folder is written once.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import zipfile
from pathlib import Path, PurePosixPath

import pytest

import core.export as export_module
from core.export import ExportOptions, SourceEvidence, plan_source_evidence
from core.import_case import ImportOptions, import_case, validate_export_package

WRITERS = ["create_export_package", "create_export_package_cancellable"]

# The two forms of a collision under the earlier names: (label, file names) per evidence
COLLISIONS = {
    "same label and same file name": [("DISK", ["disk.E01", "disk.E02"]), ("DISK", ["disk.E01", "disk.E02"])],
    "label and file name split differently": [("A", ["B_c.E01"]), ("A_B", ["c.E01"])],
}


def _export(writer: str, case_dir: Path, dest: Path, options: ExportOptions, **kwargs):
    if writer == "create_export_package":
        return export_module.create_export_package(case_dir, dest, options, **kwargs)
    return export_module.create_export_package_cancellable(
        case_dir, dest, options, cancel_check=lambda: False, **kwargs
    )


def _manifest(package: Path) -> dict:
    with zipfile.ZipFile(package) as zipf:
        return json.loads(zipf.read("export_manifest.json"))


def _add_evidence(case_dir: Path, label: str, source_path: str) -> int:
    conn = sqlite3.connect(case_dir / "test_surfsifter.sqlite")
    with conn:
        cursor = conn.execute(
            "INSERT INTO evidences(case_id, label, source_path, added_at_utc) VALUES (1, ?, ?, ?)",
            (label, source_path, "2026-12-09T00:00:00Z"),
        )
    conn.close()
    return int(cursor.lastrowid)


def _case_with_images(case_factory, tmp_path: Path, evidences: list) -> tuple[Path, dict]:
    """A case with one evidence per (label, file names), each image in a folder of its own.

    Returns the case folder and, per evidence id, the bytes of its files by file name.
    """
    images = {}
    sources = []
    for index, (label, names) in enumerate(evidences, start=1):
        folder = tmp_path / f"images_{index}"
        folder.mkdir()
        files = {}
        for name in names:
            files[name] = f"evidence {index}, file {name}".encode() * 50
            (folder / name).write_bytes(files[name])
        sources.append((label, str(folder / names[0]), files))

    first_label, first_path, first_files = sources[0]
    ctx = case_factory(case_id="CASE-186", evidence_label=first_label, source_path=first_path)
    ctx.case_conn.close()
    images[ctx.evidence_id] = first_files
    for label, path, files in sources[1:]:
        images[_add_evidence(ctx.case_dir, label, path)] = files
    return ctx.case_dir, images


@pytest.mark.parametrize("writer", WRITERS)
@pytest.mark.parametrize("collision", list(COLLISIONS))
def test_two_evidences_get_their_own_entries_and_each_its_own_image_after_the_import(
    case_factory, tmp_path: Path, writer: str, collision: str
):
    case_dir, images = _case_with_images(case_factory, tmp_path, COLLISIONS[collision])
    package = tmp_path / "out" / "package.zip"

    result = _export(writer, case_dir, package, ExportOptions(include_source_evidence=True))

    assert result.success is True, result.error_message
    with zipfile.ZipFile(package) as zipf:
        names = zipf.namelist()
    assert len(names) == len(set(names))
    sources = {entry["evidence_id"]: entry for entry in _manifest(package)["evidence_sources"]}
    assert set(sources) == set(images)
    first, second = (set(sources[evidence_id]["files"]) for evidence_id in sorted(images))
    assert first and second and not first & second
    for evidence_id, entry in sources.items():
        assert [PurePosixPath(name).name for name in entry["files"]] == sorted(images[evidence_id])
        assert {str(PurePosixPath(name).parent) for name in entry["files"]} == {
            f"evidence_sources/{evidence_id}_{entry['label']}"
        }

    assert validate_export_package(package).valid is True
    imported = import_case(package, tmp_path / "cases", ImportOptions())

    assert imported.success is True, imported.error_message
    for evidence_id, entry in sources.items():
        for name in entry["files"]:
            assert (imported.imported_path / name).read_bytes() == images[evidence_id][PurePosixPath(name).name]


# Labels of earlier versions or of the Add Folder form that are not one folder name
ODD_LABELS = ["../2_b", "a/b", "..", "a\\b", "x:y", "CON", "trailing. "]


@pytest.mark.parametrize("writer", WRITERS)
def test_a_label_that_is_not_one_folder_name_gives_one_folder_of_its_own(
    case_factory, tmp_path: Path, writer: str
):
    # "../2_b" of evidence 1 would give evidence_sources/1_../2_b/x.dd, the path
    # of evidence_sources/2_b/x.dd of evidence 2 named "b"
    evidences = [(ODD_LABELS[0], ["x.dd"]), ("b", ["x.dd"])] + [(label, ["x.dd"]) for label in ODD_LABELS[1:]]
    case_dir, images = _case_with_images(case_factory, tmp_path, evidences)
    plan = plan_source_evidence(case_dir, ExportOptions(include_source_evidence=True))

    for source in plan:
        [(_path, arcname, _category)] = source.files
        top, folder, file_name = arcname.split("/")
        assert (top, file_name) == ("evidence_sources", "x.dd")
        assert folder.startswith(f"{source.evidence_id}_")
        assert not any(ch in folder for ch in '\\:*?"<>|') and not folder.endswith((".", " "))

    package = tmp_path / "out" / "package.zip"
    result = _export(writer, case_dir, package, ExportOptions(include_source_evidence=True), source_plan=plan)
    assert result.success is True, result.error_message
    # The manifest keeps the label as it is stored
    assert {entry["label"] for entry in _manifest(package)["evidence_sources"]} == {label for label, _ in evidences}

    imported = import_case(package, tmp_path / "cases", ImportOptions())

    assert imported.success is True, imported.error_message
    paths = set()
    for source in plan:
        [(_path, arcname, _category)] = source.files
        target = (imported.imported_path / arcname).resolve()
        assert target.parent.parent == (imported.imported_path / "evidence_sources").resolve()
        assert target.read_bytes() == images[source.evidence_id]["x.dd"]
        paths.add(target)
    assert len(paths) == len(plan)


def _old_form_package(package: Path, case_dir: Path, sources: dict, dest: Path) -> None:
    """Rewrite a package without sources into one with the entry names of earlier versions.

    ``sources``: per evidence id, the files of its source; each is written as
    ``evidence_sources/<label>_<file name>``, as the export named them before #186.
    """
    manifest = _manifest(package)
    labels = {entry["evidence_id"]: entry["label"] for entry in manifest["evidence_sources"]}
    with zipfile.ZipFile(package) as old, zipfile.ZipFile(dest, "w", zipfile.ZIP_DEFLATED) as new:
        for name in old.namelist():
            if name != "export_manifest.json":
                new.writestr(name, old.read(name))
        for entry in manifest["evidence_sources"]:
            files = sources[entry["evidence_id"]]
            arcnames = [f"evidence_sources/{labels[entry['evidence_id']]}_{path.name}" for path in files]
            for path, arcname in zip(files, arcnames):
                data = path.read_bytes()
                new.writestr(arcname, data)
                manifest["file_list"].append({
                    "rel_path": arcname,
                    "size_bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "category": "evidence",
                })
            entry.update(included=True, reason=None, files=arcnames)
        manifest["total_size_bytes"] = sum(item["size_bytes"] for item in manifest["file_list"])
        new.writestr("export_manifest.json", json.dumps(manifest, indent=2, sort_keys=True))


def test_a_package_with_the_names_of_earlier_versions_still_imports(case_factory, tmp_path: Path):
    case_dir, images = _case_with_images(
        case_factory, tmp_path, [("IMAGE", ["disk.E01", "disk.E02"]), ("OTHER", ["x.dd"])]
    )
    plain = tmp_path / "out" / "plain.zip"
    assert export_module.create_export_package(case_dir, plain, ExportOptions()).success is True
    sources = {
        evidence_id: [tmp_path / f"images_{index}" / name for name in sorted(files)]
        for index, (evidence_id, files) in enumerate(sorted(images.items()), start=1)
    }
    package = tmp_path / "out" / "old_form.zip"
    _old_form_package(plain, case_dir, sources, package)
    entries = {entry["label"]: entry["files"] for entry in _manifest(package)["evidence_sources"]}
    assert entries == {
        "IMAGE": ["evidence_sources/IMAGE_disk.E01", "evidence_sources/IMAGE_disk.E02"],
        "OTHER": ["evidence_sources/OTHER_x.dd"],
    }

    validation = validate_export_package(package)
    imported = import_case(package, tmp_path / "cases", ImportOptions())

    assert validation.valid is True, validation.error_message
    assert imported.success is True, imported.error_message
    for evidence_id, files in sources.items():
        for path in files:
            label = "IMAGE" if evidence_id == min(images) else "OTHER"
            copy = imported.imported_path / "evidence_sources" / f"{label}_{path.name}"
            assert copy.read_bytes() == images[evidence_id][path.name]


def _plan_with(case_dir: Path, *files: tuple) -> list:
    """A source plan whose first evidence gives the files (path, arcname)."""
    plan = plan_source_evidence(case_dir, ExportOptions(include_source_evidence=True))
    plan[0] = SourceEvidence(
        evidence_id=plan[0].evidence_id,
        label=plan[0].label,
        source_path=plan[0].source_path,
        files=[(path, arcname, "evidence") for path, arcname in files],
    )
    return plan


@pytest.mark.parametrize("writer", WRITERS)
@pytest.mark.parametrize("taken", ["a source", "the case database", "the manifest"])
def test_a_name_given_twice_ends_the_export_before_anything_is_written(
    case_factory, tmp_path: Path, writer: str, taken: str
):
    case_dir, _images = _case_with_images(case_factory, tmp_path, [("ONE", ["one.dd"]), ("TWO", ["two.dd"])])
    first = tmp_path / "images_1" / "one.dd"
    second = tmp_path / "images_2" / "two.dd"
    name = {
        "a source": "evidence_sources/9_X/disk.dd",
        "the case database": "test_surfsifter.sqlite",
        "the manifest": "export_manifest.json",
    }[taken]
    files = [(first, name), (second, name)] if taken == "a source" else [(second, name)]
    plan = _plan_with(case_dir, *files)
    dest = tmp_path / "out" / "package.zip"
    dest.parent.mkdir()
    dest.write_bytes(b"a file the investigator chose to replace")

    result = _export(writer, case_dir, dest, ExportOptions(include_source_evidence=True), source_plan=plan)

    assert result.success is False
    assert result.error_message.startswith("Export failed: two files would get the name ")
    assert name in result.error_message and str(second) in result.error_message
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
