"""IE / Edge WebCache: log and journal files keep the name of their database (issue #113).

The log and journal files of a ``WebCacheV01.dat`` were written as
``{user}_{name}``. Two WebCache folders of the same user name (the same user
on two partitions, or two folders of one user on one partition) wrote their
logs to the same output file: the later one replaced the earlier one, and
``manifest.json`` recorded the hashes of the first for a file that held the
second. They are now named like their database:
``p{partition}_{user}_{path hash}_{name}``.
"""
from __future__ import annotations

import hashlib
import json
from collections import Counter
from pathlib import Path

import pytest

from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

WEBCACHE_DIR = "Users/A/AppData/Local/Microsoft/Windows/WebCache"
OLD_WEBCACHE_DIR = f"Windows.old/{WEBCACHE_DIR}"
LOG_NAMES = (
    "V01.log",
    "V01.chk",
    "V01tmp.log",
    "WebCacheV01.jfm",
    "V0100001.log",
    "V01res00001.jrs",
)


class TskPartitionFS(PartitionFS):
    """Accepts an absolute glob, as ``PyEwfTskFS`` does.

    The extractor globs the numbered logs and the reserved journal files next
    to the database path of the file list, which ``fls`` writes with a leading
    ``/``. ``PyEwfTskFS`` skips the empty first segment; ``MountedFS`` matches
    relative paths only, so without this the test would not see these files.
    """

    def iter_paths(self, glob_pattern: str):
        return super().iter_paths(glob_pattern.lstrip("/"))


@pytest.fixture
def config(case_context, evidence_db):
    return {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "evidence_conn": evidence_db,
    }


def write_webcache_folder(root: Path, folder: str, tag: str) -> None:
    """A WebCache folder whose files all differ from those of any other tag."""
    write_file(root, f"{folder}/WebCacheV01.dat", f"database {tag}".encode())
    for name in LOG_NAMES:
        write_file(root, f"{folder}/{name}", f"{name} {tag}".encode())


def path_hash(path: str) -> str:
    return hashlib.sha256(path.encode()).hexdigest()[:8]


def run(extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, folders):
    """Extract; ``folders`` is a list of (partition, folder, tag)."""
    roots = make_partition_roots(tmp_path)
    patch_open_ewf_partition(monkeypatch, roots, fs_class=TskPartitionFS)
    for partition, folder, tag in folders:
        write_webcache_folder(roots[partition], folder, tag)
        add_to_file_list(
            evidence_db, case_context.evidence_id, f"/{folder}/WebCacheV01.dat", partition
        )
    extractor = extractor_registry.get("ie_webcache")
    output_dir = tmp_path / "output"
    ok = extractor.run_extraction(
        TskPartitionFS(roots[1], 1, EWF_PATHS), output_dir, config, mock_callbacks()
    )
    assert ok
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert manifest["status"] == "ok"
    return manifest, output_dir


def assert_manifest_matches_output(manifest: dict, output_dir: Path, folders) -> None:
    files = manifest["files"]
    # One database and all its log and journal files per folder
    assert len(files) == len(folders) * (1 + len(LOG_NAMES))

    # Every entry has its own output file ...
    paths = Counter(f["extracted_path"] for f in files)
    assert all(count == 1 for count in paths.values()), paths
    assert len(list(output_dir.iterdir())) == len(files) + 1  # + manifest.json

    # ... whose content is the one recorded for it
    for entry in files:
        content = Path(entry["extracted_path"]).read_bytes()
        assert hashlib.md5(content).hexdigest() == entry["md5"], entry["extracted_path"]
        assert hashlib.sha256(content).hexdigest() == entry["sha256"], entry["extracted_path"]
        assert len(content) == entry["size_bytes"]

    # Each file holds the content of its own folder and partition, and is
    # named like its database
    tags = {(partition, folder): tag for partition, folder, tag in folders}
    for entry in files:
        folder = str(Path(entry["logical_path"]).parent).lstrip("/")
        partition = entry["partition_index"]
        name = Path(entry["logical_path"]).name
        tag = tags[(partition, folder)]
        prefix = f"p{partition}_A_{path_hash('/' + folder + '/WebCacheV01.dat')}_"
        assert Path(entry["extracted_path"]).name == prefix + name
        expected = f"database {tag}" if name == "WebCacheV01.dat" else f"{name} {tag}"
        assert Path(entry["extracted_path"]).read_bytes() == expected.encode()


def test_same_user_on_two_partitions(
    extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch
):
    folders = [(1, WEBCACHE_DIR, "partition 1"), (2, WEBCACHE_DIR, "partition 2")]

    manifest, output_dir = run(
        extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, folders
    )

    assert_manifest_matches_output(manifest, output_dir, folders)
    # Same path on both partitions: the prefix differs only in the partition
    hash_ = path_hash(f"/{WEBCACHE_DIR}/WebCacheV01.dat")
    assert (output_dir / f"p1_A_{hash_}_V01.log").read_bytes() == b"V01.log partition 1"
    assert (output_dir / f"p2_A_{hash_}_V01.log").read_bytes() == b"V01.log partition 2"
    assert not (output_dir / "A_V01.log").exists()


def test_two_folders_of_one_user_on_one_partition(
    extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch
):
    folders = [(1, WEBCACHE_DIR, "profile"), (1, OLD_WEBCACHE_DIR, "windows.old")]

    manifest, output_dir = run(
        extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, folders
    )

    assert_manifest_matches_output(manifest, output_dir, folders)


def test_extracted_files_audit_has_one_row_per_file(
    extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch
):
    folders = [(1, WEBCACHE_DIR, "partition 1"), (2, WEBCACHE_DIR, "partition 2")]

    manifest, _ = run(
        extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, folders
    )

    rows = evidence_db.execute(
        "SELECT dest_rel_path, partition_index, sha256 FROM extracted_files "
        "WHERE extractor_name = 'ie_webcache' AND run_id = ?",
        (manifest["run_id"],),
    ).fetchall()
    expected = {
        (Path(f["extracted_path"]).name, f["partition_index"], f["sha256"])
        for f in manifest["files"]
    }
    assert {tuple(row) for row in rows} == expected
    assert len(rows) == len(manifest["files"])


class FakeWebCacheReader:
    """Records the database each ingesting extractor opens; holds no containers."""

    opened: list[Path] = []

    def __init__(self, path):
        self.path = Path(path)

    def __enter__(self):
        FakeWebCacheReader.opened.append(self.path)
        return self

    def __exit__(self, *exc_info):
        return False

    def tables(self):
        return []

    def get_containers(self):
        return []

    def read_table(self, table_name, *args, **kwargs):
        return iter(())


@pytest.mark.parametrize(
    "name, module",
    [
        ("ie_history", "extractors.browser.ie_legacy.history.extractor"),
        ("ie_cookies", "extractors.browser.ie_legacy.cookies.extractor"),
        ("ie_downloads", "extractors.browser.ie_legacy.downloads.extractor"),
        ("ie_cache_metadata", "extractors.browser.ie_legacy.cache_metadata.extractor"),
    ],
)
def test_ingestion_of_one_database_opens_that_database(
    extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, name, module
):
    """The ingesting extractors open the database by its ``extracted_path``, not the logs."""
    folders = [(1, WEBCACHE_DIR, "partition 1")]
    manifest, output_dir = run(
        extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, folders
    )
    database = output_dir / f"p1_A_{path_hash(f'/{WEBCACHE_DIR}/WebCacheV01.dat')}_WebCacheV01.dat"
    assert database.exists()

    monkeypatch.setattr(f"{module}.WebCacheReader", FakeWebCacheReader)
    monkeypatch.setattr(f"{module}.check_ese_available", lambda: (True, "fake"))
    monkeypatch.setattr(FakeWebCacheReader, "opened", [])
    callbacks = mock_callbacks()

    extractor_registry.get(name).run_ingestion(
        output_dir, evidence_db, case_context.evidence_id, config, callbacks
    )

    assert FakeWebCacheReader.opened == [database]
    callbacks.on_error.assert_not_called()


# -- the folder of the database is not a pattern -------------------------------
#
# The numbered logs and the reserved journal files are searched next to the
# database with a pattern that starts with its folder. A "*", "?" or "[" in a
# folder name was read as a wildcard: the logs of another user's database were
# copied as logs of this one, or (with "[") its own were not found.

def user_webcache_dir(user: str) -> str:
    return f"Users/{user}/AppData/Local/Microsoft/Windows/WebCache"


@pytest.mark.parametrize(
    "user, other_user",
    [("A*", "AB"), ("A?", "AB"), ("A[BC]", "AB"), ("A [x]", "A x")],
)
def test_logs_are_taken_from_the_folder_of_their_database_only(
    extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, user, other_user
):
    folders = [
        (1, user_webcache_dir(user), "user with the character"),
        (1, user_webcache_dir(other_user), "other user"),
    ]

    manifest, _ = run(
        extractor_registry, evidence_db, case_context, config, tmp_path, monkeypatch, folders
    )

    # Every file of both folders once (without the leading "/": the numbered
    # logs are recorded as the search gives them, without it) ...
    copied = Counter(entry["logical_path"].lstrip("/") for entry in manifest["files"])
    assert copied == Counter(
        f"{folder}/{name}" for _, folder, _ in folders for name in ("WebCacheV01.dat",) + LOG_NAMES
    )
    # ... and recorded for the user whose folder it is in
    for entry in manifest["files"]:
        assert entry["user"] == entry["logical_path"].lstrip("/").split("/")[1]
    # Each copy holds the content of the file it is recorded for
    for entry in manifest["files"]:
        folder = str(Path(entry["logical_path"]).parent).lstrip("/")
        tag = next(tag for _, f, tag in folders if f == folder)
        name = Path(entry["logical_path"]).name
        content = f"database {tag}" if name == "WebCacheV01.dat" else f"{name} {tag}"
        assert Path(entry["extracted_path"]).read_bytes() == content.encode()
