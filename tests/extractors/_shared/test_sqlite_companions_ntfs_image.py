"""Each database gets the ``-wal`` of its own row, on a real NTFS image (issue #227).

``copy_sqlite_companions`` copies the ``-wal``, ``-journal`` and ``-shm`` of
a database beside its copy. Read by its path, the ``-wal`` of ``History``
and that of ``HISTORY`` in one folder were one file for The Sleuth Kit, so
one database could get the log of the other. Now each companion is read with
the file list row of exactly its path (``listed_live_rows``), by the metadata
address of that row, and its entry says how (``read_by``).

The image is made with ``mkntfs``, ``ntfscp`` and ``ewfacquirestream`` and
read with pyewf and pytsk3; the file list rows are written as ``fls`` writes
them to a real evidence database.

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib

import pytest

from core.evidence_fs import PyEwfTskFS
from core.output_paths import OutputNames
from extractors._shared.sqlite_companions import copy_sqlite_companions
from tests.fixtures.file_list_discovery import logged_texts, mock_callbacks
from tests.fixtures.ntfs_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    add_listed_rows,
    make_ntfs_e01,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]

SQLITE = b"SQLite format 3\x00"
FILES = {
    # Two databases whose names differ only in case, each with its own -wal
    # of the same size
    "History": SQLITE + b"lower" * 900,
    "HISTORY": SQLITE + b"UPPER" * 900,
    "History-wal": b"wal of lower " * 200,
    "HISTORY-wal": b"WAL OF UPPER " * 200,
    "notes.txt": b"plain notes " * 300,
}
# A database in a stream, with its -wal in a stream of the same file
STREAMS = {"notes.txt": {"Places": SQLITE + b"stream" * 700, "Places-wal": b"wal in a stream " * 150}}
DATABASES = ("History", "HISTORY", "notes.txt:Places")
CONTENT = dict(FILES)
CONTENT.update({f"notes.txt:{name}": content for name, content in STREAMS["notes.txt"].items()})
ROWS = list(CONTENT)


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_companions"), FILES, streams=STREAMS)


@pytest.fixture
def fs(e01):
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    yield evidence_fs
    evidence_fs.close()


def copy_companions(fs, output_dir, conn=None, evidence_id=None) -> dict:
    """Copy the companions of every database: database -> (read_by, copy) of its one -wal."""
    output_names = OutputNames(output_dir, own_names=["manifest.json"])
    output_dir.mkdir()
    manifest = {"status": "ok", "notes": []}
    result = {}
    for number, database in enumerate(DATABASES):
        dest_path = output_names.unique(f"database {number}.sqlite", f"/{database}")
        entries = copy_sqlite_companions(
            fs, f"/{database}", dest_path, output_dir,
            output_names=output_names, partition_index=0,
            manifest_data=manifest, callbacks=mock_callbacks(),
            evidence_conn=conn, evidence_id=evidence_id,
        )
        [wal] = entries
        assert (wal["suffix"], wal["copy_status"], wal["logical_path"]) == ("-wal", "ok", f"/{database}-wal")
        content = (output_dir / wal["extracted_path"]).read_bytes()
        assert (wal["size_bytes"], wal["md5"], wal["sha256"]) == (
            len(content), hashlib.md5(content).hexdigest(), hashlib.sha256(content).hexdigest(),
        )
        result[database] = (wal["read_by"], content)
    assert manifest["status"] == "ok"
    return result


def test_each_database_gets_the_wal_of_its_own_row(fs, evidence_db, case_context, tmp_path):
    add_listed_rows(evidence_db, case_context.evidence_id, fs, ROWS)

    copies = copy_companions(fs, tmp_path / "output", evidence_db, case_context.evidence_id)

    assert copies == {
        database: ("metadata_address", CONTENT[f"{database}-wal"]) for database in DATABASES
    }
    assert copies["History"][1] != copies["HISTORY"][1]
    # The -wal of the database in a stream is that stream, not the file
    assert copies["notes.txt:Places"][1] != FILES["notes.txt"]


@pytest.mark.parametrize("rows", ["ftk", "no_evidence_database"])
def test_without_a_usable_row_the_wal_is_read_by_its_path(rows, fs, evidence_db, case_context, tmp_path):
    """A row of a CSV import of an older case, or no evidence database at
    hand: the ``-wal`` is read by its path, as before."""
    if rows == "ftk":
        add_listed_rows(evidence_db, case_context.evidence_id, fs, ROWS, import_source="ftk")
        copies = copy_companions(fs, tmp_path / "output", evidence_db, case_context.evidence_id)
    else:
        copies = copy_companions(fs, tmp_path / "output")

    assert {database: read_by for database, (read_by, _) in copies.items()} == dict.fromkeys(DATABASES, "path")
    # The path of a stream is still read as the stream
    assert copies["notes.txt:Places"][1] == CONTENT["notes.txt:Places-wal"]
    # By path the two -wal are one file, as before
    assert copies["History"][1] == copies["HISTORY"][1]
    assert copies["History"][1] in (FILES["History-wal"], FILES["HISTORY-wal"])


# ---------------------------------------------------------------------------
# A database without a -wal of its own, next to a twin that has one
# ---------------------------------------------------------------------------

TWIN_FILES = {
    # History has no -wal. The Sleuth Kit resolves "History-wal" to
    # HISTORY-wal, the log of the other database.
    "History": SQLITE + b"lower" * 900,
    "HISTORY": SQLITE + b"UPPER" * 900,
    "HISTORY-wal": b"WAL OF UPPER " * 200,
    # A folder that is not case sensitive: the log of Cookies was written
    # under another case of its name, and no other database is beside it
    "Cookies": SQLITE + b"cookies" * 600,
    "cookies-WAL": b"wal of cookies " * 150,
}


@pytest.fixture(scope="module")
def twin_e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_companion_twin"), TWIN_FILES)


@pytest.fixture
def twin_fs(twin_e01):
    evidence_fs = PyEwfTskFS([twin_e01], partition_index=0)
    yield evidence_fs
    evidence_fs.close()


def copy_twin_companions(fs, output_dir, conn=None, evidence_id=None):
    """database -> (read_by, content) of its -wal, or None where none was
    copied; and the run log and the manifest."""
    output_names = OutputNames(output_dir, own_names=["manifest.json"])
    output_dir.mkdir()
    manifest = {"status": "ok", "notes": []}
    callbacks = mock_callbacks()
    result = {}
    for number, database in enumerate(("History", "HISTORY", "Cookies")):
        dest_path = output_names.unique(f"database {number}.sqlite", f"/{database}")
        entries = copy_sqlite_companions(
            fs, f"/{database}", dest_path, output_dir,
            output_names=output_names, partition_index=0,
            manifest_data=manifest, callbacks=callbacks,
            evidence_conn=conn, evidence_id=evidence_id,
        )
        result[database] = None
        for entry in entries:
            assert (entry["suffix"], entry["copy_status"]) == ("-wal", "ok")
            result[database] = (entry["read_by"], (output_dir / entry["extracted_path"]).read_bytes())
    return result, logged_texts(callbacks), manifest


def test_the_path_of_the_missing_wal_opens_the_wal_of_the_twin(twin_fs):
    """What The Sleuth Kit does, and why the file list is asked."""
    assert twin_fs.read_file("/History-wal") == TWIN_FILES["HISTORY-wal"]


def test_a_database_does_not_get_the_wal_of_its_twin(twin_fs, evidence_db, case_context, tmp_path):
    add_listed_rows(evidence_db, case_context.evidence_id, twin_fs)

    copies, log, manifest = copy_twin_companions(
        twin_fs, tmp_path / "output", evidence_db, case_context.evidence_id,
    )

    assert copies["History"] is None
    assert copies["HISTORY"] == ("metadata_address", TWIN_FILES["HISTORY-wal"])
    # Written in another case, and of no other database: it is the log of Cookies
    assert copies["Cookies"] == ("path", TWIN_FILES["cookies-WAL"])
    # Said in the run log; not a failed copy
    [message] = [text for text in log if "not copied" in text]
    assert "/History-wal" in message and "/HISTORY" in message
    assert manifest == {"status": "ok", "notes": []}
    assert sorted(path.name for path in (tmp_path / "output").glob("*-wal")) == [
        "database 1.sqlite-wal", "database 2.sqlite-wal",
    ]


def test_without_the_file_list_the_wal_of_the_twin_is_still_taken(twin_fs, tmp_path):
    """No evidence database at hand: nothing says whose log it is, and it is
    read by its path, as before."""
    copies, log, _ = copy_twin_companions(twin_fs, tmp_path / "output")

    assert copies["History"] == ("path", TWIN_FILES["HISTORY-wal"])
    assert not [text for text in log if "not copied" in text]
