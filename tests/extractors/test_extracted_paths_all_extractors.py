"""The ingestion reads the extracted files of the case folder it runs in (#174).

Every registered extractor ingests the minimal run of its re-ingestion
fixture (``tests/extractors/reingest_fixtures``), in a case folder
``<case>/evidences/evidence/<extractor>``:

* **moved**: ingested, the case folder moved and renamed, ingested again on a
  fresh evidence database: the same rows, no error;
* **copied**: ingested, the case folder copied, every file of the original
  spoiled, ingested in the copy on a fresh database: the same rows, so only
  files of the copy were read;
* **missing**: ingested, the files the manifest names deleted, ingested
  again: an error that names a file, and the rows of the first ingestion
  are still there.

Each in two forms: the manifest as the fixture writes it (paths relative to
the output folder), and the form of a run before #174, in which every path
of a file in the case folder is absolute. No row of the evidence database
may hold the path of the case folder.

An extractor added later is covered through its fixture, without a change
here (``test_every_registered_extractor_has_a_fixture`` in the re-ingestion
test makes sure there is one).
"""
from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Iterator, List, Tuple

import pytest

from core.database import DatabaseManager
from tests.extractors.reingest_fixtures import FIXTURES
from tests.extractors.reingest_fixtures._base import registry
from tests.extractors.test_reingest_all_extractors import (  # noqa: F401  (template_case is a fixture)
    EVIDENCE_ID,
    Callbacks,
    _snapshot,
    _tables,
    template_case,
)

MODE = "ingest_results"
FORMS = ("relative", "absolute")
EVIDENCE_FOLDER = "evidence"

# Fixtures whose manifest names no file the ingestion reads, and why
NAMES_NO_FILE = {
    "file_list": "copies no file; it ingests the listing of its run",
    "bulk_extractor": "no manifest.json; it reads the output files of the tool by their fixed names",
    "swiftbeaver": "no manifest.json; it reads the metadata files of its latest run folder by their fixed names",
    "chromium_extensions": "its ingestion reads the extension data of the manifest; the copies are kept for the audit",
}


def _keys_that_hold_paths(key: str) -> bool:
    key = key.lower()
    return "path" in key or key.endswith("_dir") or key in {
        "root", "carved_dir", "dir", "folder", "file", "local_filename", "journal_files",
    }


def _manifests(output_dir: Path) -> List[Path]:
    """The run manifests: in the output folder or in its run folders."""
    return sorted(output_dir.glob("manifest.json")) + sorted(output_dir.glob("*/manifest.json"))


def _path_values(node, manifest_dir: Path, output_dir: Path, into=None) -> Iterator[Tuple[object, object, Path]]:
    """(container, key, the file or folder it names) for every value that names one in the output.

    ``into`` replaces the (container, key) of a value given in a stand-in dict.
    """
    items = node.items() if isinstance(node, dict) else enumerate(node) if isinstance(node, list) else ()
    for key, value in items:
        if isinstance(value, list) and isinstance(key, str) and _keys_that_hold_paths(key) and all(
            isinstance(item, str) for item in value
        ):
            # A list of paths (Chromium Favicons: journal_files)
            for index, item in enumerate(value):
                yield from _path_values({"path": item}, manifest_dir, output_dir, into=(value, index))
        elif isinstance(value, (dict, list)):
            yield from _path_values(value, manifest_dir, output_dir)
        elif isinstance(value, str) and value not in ("", ".") and isinstance(key, str) and _keys_that_hold_paths(key):
            path = Path(value)
            # Relative to the output folder, to the folder of the manifest,
            # or to a folder of the output (filesystem_images: extracted/)
            candidates = [path] if path.is_absolute() else [
                output_dir / path, manifest_dir / path,
                *(folder / path for folder in sorted(output_dir.iterdir()) if folder.is_dir()),
            ]
            for candidate in candidates:
                if candidate.exists() and (candidate == output_dir or output_dir in candidate.parents):
                    yield (*(into or (node, key)), candidate)
                    break


def _named(output_dir: Path) -> List[Path]:
    named = []
    for manifest in _manifests(output_dir):
        data = json.loads(manifest.read_text())
        named += [path for _node, _key, path in _path_values(data, manifest.parent, output_dir)]
    return sorted({path for path in named if path.name != "manifest.json"})


def _make_absolute(output_dir: Path) -> None:
    """Rewrite the manifests in the form before #174: every named path absolute."""
    for manifest in _manifests(output_dir):
        data = json.loads(manifest.read_text())
        for node, key, path in list(_path_values(data, manifest.parent, output_dir)):
            node[key] = str(path)
        manifest.write_text(json.dumps(data))


def _case(root: Path, name: str) -> Path:
    return root / "evidences" / EVIDENCE_FOLDER / name


def _database(template_case: Path, folder: Path):
    shutil.copytree(template_case, folder)
    manager = DatabaseManager(folder, case_db_path=folder / "test_surfsifter.sqlite")
    return manager, manager.get_evidence_conn(EVIDENCE_ID, "evidence")


def _ingest(name: str, output_dir: Path, conn, extra: dict) -> Callbacks:
    config = {"evidence_label": "evidence", "evidence_id": EVIDENCE_ID, **extra.get("config", {})}
    callbacks = Callbacks()
    type(registry().get(name))().run_ingestion(output_dir, conn, EVIDENCE_ID, config, callbacks)
    return callbacks


def _values_holding(conn, texts: List[str]) -> List[str]:
    """``table.column`` of every value of the database that holds one of ``texts``."""
    found = []
    for table in _tables(conn):
        for _cid, column, *_rest in conn.execute(f'PRAGMA table_info("{table}")'):
            for (value,) in conn.execute(f'SELECT "{column}" FROM "{table}"'):
                if isinstance(value, str) and any(text in value for text in texts):
                    found.append(f"{table}.{column}: {value}")
    return found


def _build(name: str, tmp_path: Path, monkeypatch, form: str):
    fixture = FIXTURES[name]
    case_root = tmp_path / "first place" / "Case 1"
    output_dir = _case(case_root, name)
    output_dir.mkdir(parents=True)
    extra = fixture.build(output_dir, monkeypatch) or {}
    if form == "absolute":
        _make_absolute(output_dir)
    return fixture, case_root, output_dir, extra


@pytest.fixture
def databases(template_case, tmp_path):
    managers = []

    def _open(index: int):
        manager, conn = _database(template_case, tmp_path / f"database {index}")
        managers.append(manager)
        return conn

    yield _open
    for manager in managers:
        manager.close_all()


NAMES = sorted(registry().list_names())


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("name", NAMES)
def test_ingestion_after_a_move_of_the_case_folder(name, form, tmp_path, monkeypatch, databases):
    fixture, case_root, output_dir, extra = _build(name, tmp_path, monkeypatch, form)

    before = databases(1)
    if extra.get("prepare"):
        extra["prepare"](before)
    first = _ingest(name, output_dir, before, extra)
    assert first.errors == [], "ingestion before the move"

    moved_root = tmp_path / "second place" / "Case 1 (moved)"
    moved_root.parent.mkdir()
    shutil.move(str(case_root), str(moved_root))
    after = databases(2)
    if extra.get("prepare"):
        extra["prepare"](after)
    second = _ingest(name, _case(moved_root, name), after, extra)

    assert second.errors == [], "ingestion after the move"
    assert _snapshot(after, fixture, MODE) == _snapshot(before, fixture, MODE)
    assert _values_holding(after, [str(case_root), str(moved_root)]) == []


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("name", NAMES)
def test_ingestion_in_a_copy_reads_the_files_of_the_copy(name, form, tmp_path, monkeypatch, databases):
    fixture, case_root, output_dir, extra = _build(name, tmp_path, monkeypatch, form)

    original = databases(1)
    if extra.get("prepare"):
        extra["prepare"](original)
    _ingest(name, output_dir, original, extra)

    copy_root = tmp_path / "copy" / "Case 1"
    shutil.copytree(case_root, copy_root)
    for path in output_dir.rglob("*"):
        if path.is_file() and path.name != "manifest.json":
            path.write_bytes(b"spoiled: this file of the original must not be read")
    copy = databases(2)
    if extra.get("prepare"):
        extra["prepare"](copy)
    callbacks = _ingest(name, _case(copy_root, name), copy, extra)

    assert callbacks.errors == []
    assert _snapshot(copy, fixture, MODE) == _snapshot(original, fixture, MODE)
    assert _values_holding(copy, [str(case_root), str(copy_root)]) == []


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("name", NAMES)
def test_a_missing_file_is_an_error_and_keeps_the_rows(name, form, tmp_path, monkeypatch, databases):
    fixture, _case_root, output_dir, extra = _build(name, tmp_path, monkeypatch, form)
    named = _named(output_dir)
    if name in NAMES_NO_FILE:
        assert named == [], f"{name} names files now: take it off NAMES_NO_FILE"
        return
    assert named, f"the manifest of {name} names no file; if right, add it to NAMES_NO_FILE with the reason"

    conn = databases(1)
    if extra.get("prepare"):
        extra["prepare"](conn)
    first = _ingest(name, output_dir, conn, extra)
    assert first.errors == []
    rows = _snapshot(conn, fixture, MODE)

    for path in named:
        if path.is_dir():
            shutil.rmtree(path)
        elif path.exists():
            path.unlink()
    second = _ingest(name, output_dir, conn, extra)

    assert second.errors, "a missing file gave no error"
    names = {path.name for path in named}
    assert any(name_ in error for error in second.errors for name_ in names), second.errors
    assert _snapshot(conn, fixture, MODE) == rows, "rows of the earlier ingestion were changed"
