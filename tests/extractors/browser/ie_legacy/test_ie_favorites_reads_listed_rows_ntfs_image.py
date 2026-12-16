"""IE Favorites reads every file by its file list row, on a real NTFS image (issue #227).

A ``.url`` file read by its path could be the content of another file: the
row of an alternate data stream (``Favorites notes.txt:x.url``) gave the bytes
of the file itself, and two names of one folder that differ only in case
(``Favorites twin.url``, ``Favorites TWIN.url``) both gave the bytes of one
of the two. Now the extractor reads with the row (``read_listed_file``), by
the metadata address where the entry there is proven to be the listed file,
and its manifest entry says how (``read_by``).

The whole run: the image is made with ``mkntfs``, ``ntfscp`` and
``ewfacquirestream`` and read with pyewf and pytsk3, the file list rows are
written as ``fls`` writes them, and the discovery finds the files itself
(``*.url`` below a path with ``Favorites``; ``ntfscp`` makes no folders, so
the names in the root folder carry the word).

Marker ``e01``: no CI job runs it; skipped where a program is missing.
"""
from __future__ import annotations

import hashlib
import json

import pytest

from core.evidence_fs import PyEwfTskFS
from tests.fixtures.file_list_discovery import mock_callbacks
from tests.fixtures.ntfs_image import (
    PROGRAMS_MISSING,
    PROGRAMS_MISSING_REASON,
    add_listed_rows,
    listed_rows,
    make_ntfs_e01,
)

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
]


def shortcut(url: str) -> bytes:
    return f"[InternetShortcut]\r\nURL={url}\r\n".encode() + b"; padding\r\n" * 60


FILES = {
    # Two names that differ only in case, of the same size
    "Favorites twin.url": shortcut("https://lower.example/"),
    "Favorites TWIN.url": shortcut("https://UPPER.example/"),
    "Favorites plain.url": shortcut("https://plain.example/"),
    "Favorites notes.txt": b"plain notes " * 300,
}
STREAMS = {"Favorites notes.txt": {"x.url": shortcut("https://stream.example/")}}
STREAM_ROW = "Favorites notes.txt:x.url"
STREAM_CONTENT = STREAMS["Favorites notes.txt"]["x.url"]
TWINS = ("Favorites twin.url", "Favorites TWIN.url")
ALL_ROWS = [*FILES, STREAM_ROW]


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(tmp_path_factory.mktemp("ntfs_favorites"), FILES, streams=STREAMS)


def run(
    e01, evidence_db, case_context, extractor_registry, output_dir, import_source="fls", partition_index=0,
):
    """Run IE Favorites on the image: path -> (manifest entry, copy)."""
    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    try:
        add_listed_rows(
            evidence_db, case_context.evidence_id, evidence_fs, ALL_ROWS,
            import_source=import_source, partition_index=partition_index,
        )
        ok = extractor_registry.get("ie_favorites").run_extraction(
            evidence_fs, output_dir,
            {
                "evidence_id": case_context.evidence_id,
                "evidence_label": case_context.evidence_label,
                "evidence_conn": evidence_db,
            },
            mock_callbacks(),
        )
    finally:
        evidence_fs.close()
    manifest = json.loads((output_dir / "manifest.json").read_text())
    assert ok is True
    assert manifest["status"] == "ok"
    return {
        entry["logical_path"].lstrip("/"): (entry, (output_dir / entry["extracted_path"]).read_bytes())
        for entry in manifest["files"]
    }


def test_each_row_gives_its_own_content_and_says_how_it_was_read(
    e01, evidence_db, case_context, extractor_registry, tmp_path,
):
    copies = run(e01, evidence_db, case_context, extractor_registry, tmp_path / "output")

    # The discovery takes the .url files and the stream whose name ends in .url
    assert set(copies) == {*TWINS, "Favorites plain.url", STREAM_ROW}
    expected = {name: FILES[name] for name in copies if name in FILES}
    expected[STREAM_ROW] = STREAM_CONTENT
    for name, (entry, content) in copies.items():
        assert content == expected[name], name
        assert entry["read_by"] == "metadata_address", name
        assert (entry["size_bytes"], entry["md5"], entry["sha256"]) == (
            len(expected[name]),
            hashlib.md5(expected[name]).hexdigest(), hashlib.sha256(expected[name]).hexdigest(),
        ), name
    # The stream row: the bytes of the stream, never those of the file
    assert copies[STREAM_ROW][1] != FILES["Favorites notes.txt"]
    # Two names that differ only in case: two copies, each its own
    assert copies[TWINS[0]][1] != copies[TWINS[1]][1]
    assert copies[TWINS[0]][0]["extracted_path"] != copies[TWINS[1]][0]["extracted_path"]


@pytest.mark.parametrize("import_source, partition_index", [
    # A CSV import of an older case: the inode may be the number of another tool
    ("ftk", 0),
    # A row without a partition number: the partition is chosen when it is
    # opened, and the address may belong to another one
    ("fls", -1),
], ids=["csv_import", "no_partition_number"])
def test_rows_without_a_usable_address_are_read_by_their_path(
    import_source, partition_index, e01, evidence_db, case_context, extractor_registry, tmp_path,
):
    """Rows whose address may not be used: the files are read by their path, as before."""
    copies = run(
        e01, evidence_db, case_context, extractor_registry, tmp_path / "output",
        import_source=import_source, partition_index=partition_index,
    )

    assert {name: entry["read_by"] for name, (entry, _) in copies.items()} == dict.fromkeys(copies, "path")
    assert copies["Favorites plain.url"][1] == FILES["Favorites plain.url"]
    # The path of a stream is still read as the stream
    assert copies[STREAM_ROW][1] == STREAM_CONTENT
    # By path the two names are one file, as before
    assert copies[TWINS[0]][1] == copies[TWINS[1]][1]
    assert copies[TWINS[0]][1] in (FILES[TWINS[0]], FILES[TWINS[1]])


def test_the_times_of_a_favorite_are_those_of_its_own_entry(
    e01, evidence_db, case_context, extractor_registry, tmp_path, monkeypatch,
):
    """The created and modified times of a favorite are taken from the entry
    its content is read from. By path, both twins had the times of one file."""
    asked = {}
    stat_listed = PyEwfTskFS.stat_listed

    def recording(self, path, **arguments):
        stat = stat_listed(self, path, **arguments)
        asked[path.lstrip("/")] = stat.inode
        return stat

    monkeypatch.setattr(PyEwfTskFS, "stat_listed", recording)

    copies = run(e01, evidence_db, case_context, extractor_registry, tmp_path / "output")

    evidence_fs = PyEwfTskFS([e01], partition_index=0)
    try:
        addresses = {name: address for name, (address, _) in listed_rows(evidence_fs).items()}
    finally:
        evidence_fs.close()
    assert asked == {name: addresses[name] for name in copies}
    assert asked[TWINS[0]] != asked[TWINS[1]]
