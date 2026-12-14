"""
Chromium Cache: every cache folder of the evidence gets an output folder of its own.

The files of a cache have the same names in every cache folder (``index``,
``data_0``, ``f_000001``). Cache folders of the same partition, browser and
profile name are kept apart by an id made from the path of the cache folder.
Up to 0.5.0-beta the id had 8 hex characters of MD5: two paths with the same
id are found in a few ten thousand tries, so an evidence could be prepared
so that two of its cache folders shared one output folder, where their files
replaced each other and the ingestion read the two caches as one. The id has
32 characters of SHA-256 now.

A run that was started with the short id keeps it when it is resumed, so
that the files of one cache folder stay in one output folder. A run records
the length of its ids in its partial manifest; which ids a resumed run has
is read from there and not from the paths of the copied files, whose names
come from the evidence.
"""
from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from pathlib import Path

import pytest

from core.evidence_fs import MountedFS
from tests.fixtures.browser_search_limit import search_only
from extractors.browser.chromium.cache import extractor as cache_module
from extractors.browser.chromium.cache._manifest import (
    find_incomplete_extraction,
    write_partial_manifest,
)
from extractors.browser.chromium.cache._workers import (
    CACHE_DIR_ID_LENGTH,
    SHORT_CACHE_DIR_ID_LENGTH,
    cache_dir_id,
    resumed_run_has_short_cache_dir_ids,
)
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

CACHE_FILES = ("index", "data_0", "f_000001")


def _root(number: int) -> str:
    """The folder of an application with an embedded Chromium; two signals make it one."""
    return f"ProgramData/App{number}/User Data"


def _cache_dir(number: int) -> str:
    return f"{_root(number)}/Default/Cache/Cache_Data"


@lru_cache(maxsize=None)
def same_short_id() -> tuple[int, int]:
    """Two applications whose cache folders have the same id of 8 characters (the first pair by number)."""
    seen: dict[str, int] = {}
    number = 0
    while True:
        short = hashlib.md5(_cache_dir(number).encode("utf-8")).hexdigest()[:8]
        if short in seen:
            return seen[short], number
        seen[short] = number
        number += 1


def _content(number: int, name: str) -> bytes:
    return f"{name} of application {number}".encode()


def _add_application(conn, evidence_id: int, root: Path, number: int, partition_index: int) -> None:
    paths = [
        f"{_root(number)}/Local State",
        f"{_root(number)}/Default/History",
        f"{_root(number)}/Default/Network/Cookies",
    ]
    for path in paths:
        write_file(root, path, b"x")
        add_to_file_list(conn, evidence_id, f"/{path}", partition_index)
    for name in CACHE_FILES:
        path = f"{_cache_dir(number)}/{name}"
        write_file(root, path, _content(number, name))
        add_to_file_list(conn, evidence_id, f"/{path}", partition_index)


def _config(conn, evidence_id: int, **extra) -> dict:
    return {
        "evidence_conn": conn,
        "evidence_id": evidence_id,
        **extra,
    }


def _folders_by_application(output_dir: Path, manifest: dict) -> dict[int, set[Path]]:
    """Application number -> the output folders its cache files were copied to."""
    folders: dict[int, set[Path]] = {}
    for entry in manifest["files"]:
        number = int(entry["logical_path"].split("/App")[1].split("/")[0])
        folders.setdefault(number, set()).add((output_dir / entry["extracted_path"]).parent)
    return folders


@pytest.fixture(params=["image", "folder"])
def evidence(request, tmp_path, monkeypatch):
    """(filesystem, root of the files, partition of the file list rows) for an image and for a folder.

    The caches are below embedded roots and the subject is their folder id,
    not the browser coverage: the runs search Chrome only besides them.
    """
    search_only(monkeypatch, "cache_simple", ("chrome",))
    if request.param == "image":
        # The files are on partition 2; worker threads copy them
        roots = make_partition_roots(tmp_path)
        patch_open_ewf_partition(monkeypatch, roots)
        return PartitionFS(roots[1], 1, EWF_PATHS), roots[2], 2
    # A folder added as evidence is copied in one thread
    root = tmp_path / "folder"
    root.mkdir()
    return MountedFS(root), root, -1


# --- the id -----------------------------------------------------------------

def test_two_paths_with_the_same_short_id_exist_and_their_ids_differ_now():
    first, second = same_short_id()

    assert first != second
    assert cache_dir_id(_cache_dir(first), short=True) == cache_dir_id(_cache_dir(second), short=True)
    assert cache_dir_id(_cache_dir(first)) != cache_dir_id(_cache_dir(second))


def test_the_id_is_long_enough_that_no_two_paths_with_the_same_id_can_be_made():
    """128 bits: about 2^64 tries for two paths with the same id."""
    assert CACHE_DIR_ID_LENGTH * 4 >= 128
    assert len(cache_dir_id("Users/x/Cache")) == CACHE_DIR_ID_LENGTH


def test_names_that_are_not_valid_unicode_keep_ids_of_their_own():
    """A name read from a disk can hold half of a surrogate pair; the short id took every such character for "?"."""
    first, second = "Users/x/Cache\udc80/Cache_Data", "Users/x/Cache\udc81/Cache_Data"

    assert cache_dir_id(first, short=True) == cache_dir_id(second, short=True)
    assert cache_dir_id(first) != cache_dir_id(second)


def test_the_id_is_a_folder_name():
    for path in ("", "/", "..", "a/../../b", "C:\\x", "Users/Ünï 日本/Cache", "x" * 5000):
        folder = cache_dir_id(path)
        assert len(folder) == CACHE_DIR_ID_LENGTH
        assert set(folder) <= set("0123456789abcdef")


# --- a run ------------------------------------------------------------------

def test_cache_folders_with_the_same_short_id_get_output_folders_of_their_own(
    evidence, tmp_path, evidence_db, case_context
):
    fs, root, partition_index = evidence
    first, second = same_short_id()
    for number in (first, second):
        _add_application(evidence_db, case_context.evidence_id, root, number, partition_index)
    output_dir = tmp_path / "output"

    ok = CacheSimpleExtractor().run_extraction(
        fs, output_dir, _config(evidence_db, case_context.evidence_id), mock_callbacks()
    )

    manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
    assert ok is True
    assert manifest["status"] == "ok"
    assert len(manifest["files"]) == 2 * len(CACHE_FILES)
    folders = _folders_by_application(output_dir, manifest)
    assert set(folders) == {first, second}
    assert len(folders[first]) == 1 and len(folders[second]) == 1
    assert folders[first] != folders[second]
    for number in (first, second):
        (folder,) = folders[number]
        assert len(folder.name) == CACHE_DIR_ID_LENGTH
        assert {path.name: path.read_bytes() for path in folder.iterdir()} == {
            name: _content(number, name) for name in CACHE_FILES
        }


def test_the_folder_name_is_the_id_of_the_cache_folder_path(evidence, tmp_path, evidence_db, case_context):
    fs, root, partition_index = evidence
    _add_application(evidence_db, case_context.evidence_id, root, 1, partition_index)
    output_dir = tmp_path / "output"

    CacheSimpleExtractor().run_extraction(
        fs, output_dir, _config(evidence_db, case_context.evidence_id), mock_callbacks()
    )

    manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
    (folder,) = _folders_by_application(output_dir, manifest)[1]
    assert folder.name == cache_dir_id(_cache_dir(1))
    assert folder.parent.name.endswith("_chromium_embedded_Default")


# --- a resumed run ------------------------------------------------------------

def _record_partial_manifests(monkeypatch) -> list:
    """Make a run write its partial manifest after every file; returns the id lengths it records there."""
    lengths = []
    write = cache_module.write_partial_manifest

    def write_and_read(run_dir, *args, **kwargs):
        write(run_dir, *args, **kwargs)
        lengths.append(json.loads((run_dir / "manifest.partial.json").read_text())["cache_dir_id_length"])

    monkeypatch.setattr(cache_module, "write_partial_manifest", write_and_read)
    monkeypatch.setattr(cache_module, "FLUSH_INTERVAL_FILES", 1)
    return lengths


def _resume(
    monkeypatch, evidence, tmp_path, evidence_db, case_context, copied_folder_name,
    recorded_length=None, **config,
):
    """
    Resume a run that has copied ``index`` of application 1 into a folder of the given name.

    ``recorded_length`` is what its partial manifest says about the length of
    the ids (nothing in a run of a version up to 0.5.0-beta). Returns the
    output folder of the cache, the log lines, and the lengths that the
    resumed run recorded in the partial manifests it wrote.
    """
    fs, root, partition_index = evidence
    _add_application(evidence_db, case_context.evidence_id, root, 1, partition_index)
    output_dir = tmp_path / "output"
    run_dir = output_dir / "20260101T000000_resumed"
    # A folder has no partitions; its rows and its output folder have -1
    copied = Path(run_dir.name) / f"p{partition_index}_chromium_embedded_Default" / copied_folder_name / "index"
    (output_dir / copied).parent.mkdir(parents=True)
    (output_dir / copied).write_bytes(_content(1, "index"))
    recorded = {} if recorded_length is None else {"cache_dir_id_length": recorded_length}
    (run_dir / "manifest.partial.json").write_text(json.dumps({
        "run_id": run_dir.name,
        "status": "in_progress",
        "hash_mode": "extraction",
        **recorded,
        "files": [{
            "source_path": f"{_cache_dir(1)}/index",
            "logical_path": f"{_cache_dir(1)}/index",
            "partition_index": partition_index,
            "extracted_path": str(copied),
        }],
        "statistics": {
            "cache_files_discovered": 3, "cache_files_copied": 1,
            "cache_files_skipped": 0, "cache_files_failed": 0, "bytes_copied": 5,
        },
    }))
    monkeypatch.setattr(
        CacheSimpleExtractor, "_prompt_resume_action",
        lambda self, info: cache_module.ResumeAction.CONTINUE,
    )
    written = _record_partial_manifests(monkeypatch)
    callbacks = mock_callbacks()

    ok = CacheSimpleExtractor().run_extraction(
        fs, output_dir, _config(evidence_db, case_context.evidence_id, **config),
        callbacks,
    )

    assert ok is True
    manifest = json.loads((run_dir / "manifest.json").read_text())
    assert len(manifest["files"]) == len(CACHE_FILES)
    (folder,) = _folders_by_application(output_dir, manifest)[1]
    log = [str(call.args[0]) for call in callbacks.on_log.call_args_list]
    assert written, "the resumed run wrote no partial manifest"
    return folder, log, written


def test_a_resumed_run_of_an_earlier_version_keeps_its_short_folder_names(
    monkeypatch, evidence, tmp_path, evidence_db, case_context
):
    """The rest of the cache goes into the folder that already holds its ``index``."""
    short = cache_dir_id(_cache_dir(1), short=True)

    folder, log, written = _resume(monkeypatch, evidence, tmp_path, evidence_db, case_context, short)

    assert folder.name == short
    assert sorted(path.name for path in folder.iterdir()) == sorted(CACHE_FILES)
    assert any("keeps the short names of its cache folders" in line for line in log)
    # so that it keeps them when it is resumed once more
    assert set(written) == {SHORT_CACHE_DIR_ID_LENGTH}


def test_a_run_of_an_earlier_version_that_was_resumed_before_keeps_its_short_folder_names(
    monkeypatch, evidence, tmp_path, evidence_db, case_context
):
    short = cache_dir_id(_cache_dir(1), short=True)

    folder, log, written = _resume(
        monkeypatch, evidence, tmp_path, evidence_db, case_context, short,
        recorded_length=SHORT_CACHE_DIR_ID_LENGTH,
    )

    assert folder.name == short
    assert sorted(path.name for path in folder.iterdir()) == sorted(CACHE_FILES)
    assert set(written) == {SHORT_CACHE_DIR_ID_LENGTH}


def test_a_resumed_run_of_this_version_goes_on_with_the_long_names(
    monkeypatch, evidence, tmp_path, evidence_db, case_context
):
    long_id = cache_dir_id(_cache_dir(1))

    folder, log, written = _resume(
        monkeypatch, evidence, tmp_path, evidence_db, case_context, long_id,
        recorded_length=CACHE_DIR_ID_LENGTH,
    )

    assert folder.name == long_id
    assert sorted(path.name for path in folder.iterdir()) == sorted(CACHE_FILES)
    assert not any("short names" in line for line in log)
    assert set(written) == {CACHE_DIR_ID_LENGTH}


def test_a_resumed_run_has_the_run_id_of_this_run_and_names_the_run_it_resumed(
    monkeypatch, evidence, tmp_path, evidence_db, case_context
):
    """Issue #168: the run id of the worker, in the folder of the run it resumes."""
    run_id = "20261211T080000_aaaaaaaa"

    _resume(
        monkeypatch, evidence, tmp_path, evidence_db, case_context, cache_dir_id(_cache_dir(1)),
        recorded_length=CACHE_DIR_ID_LENGTH, run_id=run_id,
    )

    output_dir = tmp_path / "output"
    assert [path.name for path in output_dir.iterdir()] == ["20260101T000000_resumed"]
    manifest = json.loads((output_dir / "20260101T000000_resumed" / "manifest.json").read_text())
    assert manifest["run_id"] == run_id
    assert (
        "This run resumed the run 20260101T000000_resumed; its files are in the folder "
        "20260101T000000_resumed"
    ) in manifest["notes"]


def test_a_new_run_records_the_length_of_its_ids(monkeypatch, evidence, tmp_path, evidence_db, case_context):
    fs, root, partition_index = evidence
    _add_application(evidence_db, case_context.evidence_id, root, 1, partition_index)
    written = _record_partial_manifests(monkeypatch)

    ok = CacheSimpleExtractor().run_extraction(
        fs, tmp_path / "output", _config(evidence_db, case_context.evidence_id), mock_callbacks()
    )

    assert ok is True
    assert written and set(written) == {CACHE_DIR_ID_LENGTH}


def test_the_partial_manifest_gives_the_length_back(tmp_path):
    for number, (arguments, expected) in enumerate([
        ({}, CACHE_DIR_ID_LENGTH),
        ({"cache_dir_id_length": SHORT_CACHE_DIR_ID_LENGTH}, SHORT_CACHE_DIR_ID_LENGTH),
    ]):
        output_dir = tmp_path / f"output{number}"
        run_dir = output_dir / "run"
        run_dir.mkdir(parents=True)

        write_partial_manifest(run_dir, "run", 1, [], {}, "extraction", **arguments)

        assert find_incomplete_extraction(output_dir)["cache_dir_id_length"] == expected


def test_a_partial_manifest_of_an_earlier_version_has_no_length(tmp_path):
    run_dir = tmp_path / "output" / "run"
    run_dir.mkdir(parents=True)
    (run_dir / "manifest.partial.json").write_text(json.dumps({"run_id": "run", "files": []}))

    assert find_incomplete_extraction(tmp_path / "output")["cache_dir_id_length"] is None


SHORT_FOLDER = [{"extracted_path": "run/p1_chrome_Default/0a1b2c3d/index"}]
LONG_FOLDER = [{"extracted_path": "run/p1_chrome_Default/" + "0a1b2c3d" * 4 + "/index"}]
# On a Linux host a file name of the evidence can hold "\": it reads like a folder with a short id
NAME_LIKE_A_SHORT_FOLDER = [{"extracted_path": "run/p1_chrome_Default/" + "0a1b2c3d" * 4 + "/0a1b2c3d\\1234_0"}]


@pytest.mark.parametrize("recorded_length, files, expected", [
    # a run of this version: what it recorded counts, whatever its files are named
    (CACHE_DIR_ID_LENGTH, [], False),
    (CACHE_DIR_ID_LENGTH, LONG_FOLDER, False),
    (CACHE_DIR_ID_LENGTH, NAME_LIKE_A_SHORT_FOLDER, False),
    (CACHE_DIR_ID_LENGTH, SHORT_FOLDER, False),
    # a run of an earlier version that this version resumed before
    (SHORT_CACHE_DIR_ID_LENGTH, SHORT_FOLDER, True),
    (SHORT_CACHE_DIR_ID_LENGTH, [], True),
    # a run of an earlier version: short, if it has copied a file
    (None, SHORT_FOLDER, True),
    (None, [{"source_path": "x"}], True),
    (None, [], False),
    # not a length this version writes
    (16, SHORT_FOLDER, False),
    ("8", SHORT_FOLDER, False),
])
def test_which_resumed_runs_have_short_folder_names(recorded_length, files, expected):
    assert resumed_run_has_short_cache_dir_ids(recorded_length, files) is expected
