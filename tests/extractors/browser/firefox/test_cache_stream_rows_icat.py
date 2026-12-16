"""Firefox Cache with icat: the row of an alternate data stream (issue #227).

On an image, Firefox Cache reads its files with SleuthKit ``icat`` by the
inode of the file list row. The file list has a row of its own for an
alternate data stream of an NTFS file (``<entry>:Zone.Identifier``), with
the number of the MFT entry of the file and the id of the attribute of the
stream (``101-128-5``). Given the number of the entry alone, ``icat`` reads
the default data: the content of the cache entry itself was stored under the
path of the stream. For such a row ``icat`` is now given the address with the
attribute, and reads the stream.

The stand-in for ``icat`` here records what it was given. ``icat`` itself is
run on a real NTFS image in ``test_cache_icat_stream_ntfs_image.py``.
"""
from __future__ import annotations

import hashlib
import json

import pytest

from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.browser.firefox.cache import extractor as cache_extractor
from extractors.browser.firefox.cache.strategies import IcatExtractionStrategy
from extractors.browser.firefox.cache.strategies import icat as icat_module
from extractors.browser.firefox.cache.strategies.base import DiscoveredFile, IcatResult
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)

RUN_ID = "20260101_000000"
ENTRIES = "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/cache2/entries"
ENTRY = f"{ENTRIES}/0123456789ABCDEF0123456789ABCDEF01234567"
STREAM = f"{ENTRY}:Zone.Identifier"
OTHER = f"{ENTRIES}/{'B' * 40}"
CONTENT = {
    ENTRY: b"the cache entry itself",
    STREAM: b"[ZoneTransfer]\r\nZoneId=3\r\n",
    OTHER: b"another cache entry",
}
# The inode column as fls writes it: <MFT entry>-<attribute type>-<attribute id>
INODES = {ENTRY: "101-128-2", STREAM: "101-128-5", OTHER: "102-128-2"}
PARTITION_1_SECTORS = 2048


def discovered(path: str, inode, listed_inode) -> DiscoveredFile:
    return DiscoveredFile(path=path.lstrip("/"), partition_index=1, inode=inode, listed_inode=listed_inode)


class TestIcatAddress:
    def test_row_of_a_stream_has_the_address_with_its_attribute(self):
        assert discovered(STREAM, 101, "101-128-5").icat_address == "101-128-5"

    def test_file_has_its_inode(self):
        """As before: the number of the entry, which names the default data."""
        assert discovered(ENTRY, 101, "101-128-2").icat_address == 101

    def test_name_with_a_colon_on_a_file_system_without_attributes_has_its_inode(self):
        assert discovered(f"{ENTRIES}/a:b", 4711, "4711").icat_address == 4711
        assert discovered(f"{ENTRIES}/a:b", 4711, None).icat_address == 4711

    def test_colon_in_a_folder_name_does_not_count(self):
        assert discovered("Users/a:b/cache2/entries/ABC", 101, "101-128-5").icat_address == 101

    @pytest.mark.parametrize(
        "listed_inode",
        ["102-128-5", "101-128", "101-128-5-1", "101-128-x", " 101-128-5", "101-128-5\n", "", "x"],
    )
    def test_text_that_is_not_the_address_of_the_inode_is_not_handed_on(self, listed_inode):
        assert discovered(STREAM, 101, listed_inode).icat_address == 101

    @pytest.mark.parametrize("inode, listed_inode", [(None, "101-128-5"), (0, "0-128-5")])
    def test_no_inode_is_no_address(self, inode, listed_inode):
        """Inode 0 is ``$MFT`` on NTFS, never a cache file (#119)."""
        assert discovered(STREAM, inode, listed_inode).icat_address is None


@pytest.fixture
def root(tmp_path):
    path = tmp_path / "partition1"
    for source, content in CONTENT.items():
        write_file(path, source.lstrip("/"), content)
    return path


@pytest.fixture
def output_dir(case_context):
    evidence_dir = case_context.manager.evidence_db_path(
        case_context.evidence_id, case_context.evidence_label
    ).parent
    return evidence_dir / "cache_firefox"


@pytest.fixture
def icat_runs(monkeypatch, root):
    """icat is available; the stand-in records the address it is given and
    writes what icat reads at it: the stream for the address of the stream,
    the file itself for the number of its entry."""
    monkeypatch.setattr(cache_extractor, "icat_available", lambda: True)
    monkeypatch.setattr(icat_module, "get_sleuthkit_bin", lambda name: f"/usr/bin/{name}")
    monkeypatch.setattr(icat_module, "get_sleuthkit_version", lambda path: "The Sleuth Kit ver 4.12.1")
    monkeypatch.setattr(
        "core.evidence_fs.list_ewf_partitions",
        lambda ewf_paths: [{"index": 1, "offset": PARTITION_1_SECTORS * 512}],
    )
    at_address = {"101": ENTRY, "101-128-2": ENTRY, "101-128-5": STREAM, "102": OTHER, "102-128-2": OTHER}
    runs = []

    def run_icat(self, e01_path, inode, output_path, offset=0):
        runs.append(inode)
        output_path.write_bytes(CONTENT[at_address[str(inode)]])
        return IcatResult(
            success=True, output_path=output_path, file_size=output_path.stat().st_size,
            command=["icat", "-o", str(offset), e01_path, str(inode)], exit_code=0,
        )

    monkeypatch.setattr(IcatExtractionStrategy, "_run_icat_single", run_icat)
    return runs


def test_icat_reads_the_stream_for_the_row_of_a_stream(
    icat_runs, root, output_dir, case_context, evidence_db,
):
    for path, inode in INODES.items():
        add_to_file_list(
            evidence_db, case_context.evidence_id, path, 1,
            inode=inode, import_source="fls", size_bytes=len(CONTENT[path]),
        )
    config = {
        "evidence_id": case_context.evidence_id,
        "evidence_label": case_context.evidence_label,
        "case_root": case_context.case_dir,
        "case_db_path": case_context.case_db_path,
        "run_id": RUN_ID,
        "evidence_conn": evidence_db,
    }

    ok = CacheFirefoxExtractor().run_extraction(
        PartitionFS(root, 1, EWF_PATHS), output_dir, config, mock_callbacks(),
    )

    assert ok is True
    # The stream by the address with its attribute, the files by their inode
    assert sorted(icat_runs, key=str) == [101, "101-128-5", 102]
    manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
    assert manifest["status"] == "ok"
    entries = {entry["source_path"]: entry for entry in manifest["files"]}
    assert set(entries) == {path.lstrip("/") for path in CONTENT}
    for path, content in CONTENT.items():
        entry = entries[path.lstrip("/")]
        assert entry["success"] is True, entry
        assert (output_dir / RUN_ID / entry["extracted_path"]).read_bytes() == content
        assert entry["sha256"] == hashlib.sha256(content).hexdigest()
    stream = entries[STREAM.lstrip("/")]
    # Never the content of the cache entry under the path of its stream
    assert stream["sha256"] != entries[ENTRY.lstrip("/")]["sha256"]
    assert stream["inode"] == 101
    assert stream["icat"]["command"][-1] == "101-128-5"
    assert entries[ENTRY.lstrip("/")]["icat"]["command"][-1] == "101"
