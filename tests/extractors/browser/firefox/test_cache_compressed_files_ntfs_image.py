"""Firefox Cache with the real ``icat`` on files that Windows stores compressed (issue #254).

The NTFS image holds an ordinary cache entry, one stored compressed through
WOF, one whose reparse point names an algorithm that is not known, one whose
reparse point is not that of WOF, and a compressed index. The files lie in the root folder (``ntfscp`` makes no
folders); the file list rows give them the path of a cache folder. The file
system of the row is opened at the metadata address of the row, which is
proven by the name and the size of the file.

Marker ``e01``: no CI job runs it; skipped where a program is missing. The
same rules run in CI with stand-ins in ``test_cache_compressed_files.py``.
"""
from __future__ import annotations

import hashlib
import json

import pytest

from core.evidence_fs import PyEwfTskFS
from extractors.browser.firefox.cache import CacheFirefoxExtractor
from extractors.system.file_list.sleuthkit_utils import get_sleuthkit_bin
from tests.fixtures.cache2.generate_fixtures import create_cache2_entry
from tests.fixtures.file_list_discovery import add_to_file_list, mock_callbacks
from tests.fixtures.ntfs_image import PROGRAMS_MISSING, PROGRAMS_MISSING_REASON, listed_rows, make_ntfs_e01
from tests.fixtures.wof_data import compressible, reparse_point, wof_stream

pytestmark = [
    pytest.mark.e01,
    pytest.mark.skipif(PROGRAMS_MISSING, reason=PROGRAMS_MISSING_REASON),
    pytest.mark.skipif(get_sleuthkit_bin("icat") is None, reason="icat (SleuthKit) is not installed"),
]

RUN_ID = "20260101_000000"
CACHE2 = "/Users/alice/AppData/Local/Mozilla/Firefox/Profiles/abc123.default-release/cache2"


def cache_entry(key: str) -> tuple[str, bytes]:
    content = create_cache2_entry(
        body=compressible(9000), cache_key=key,
        elements={"response-head": "HTTP/1.1 200 OK\r\nContent-Type: text/javascript\r\n"},
    )
    return hashlib.sha1(key.encode()).hexdigest().upper(), content


PLAIN, PLAIN_CONTENT = cache_entry(":http://example.com/plain.js")
PACKED, PACKED_CONTENT = cache_entry(":http://example.com/packed.js")
BROKEN, BROKEN_CONTENT = cache_entry(":http://example.com/broken.js")
OTHER_TAG, OTHER_TAG_CONTENT = cache_entry(":http://example.com/other_tag.js")
INDEX_CONTENT = compressible(6000, b"index")


@pytest.fixture(scope="module")
def e01(tmp_path_factory):
    pytest.importorskip("pyewf")
    pytest.importorskip("pytsk3")
    return make_ntfs_e01(
        tmp_path_factory.mktemp("ntfs_icat_wof"),
        {PLAIN: PLAIN_CONTENT},
        wof_files={
            PACKED: (len(PACKED_CONTENT), wof_stream(PACKED_CONTENT), reparse_point()),
            BROKEN: (len(BROKEN_CONTENT), wof_stream(BROKEN_CONTENT), reparse_point(algorithm=9)),
            OTHER_TAG: (
                len(OTHER_TAG_CONTENT), wof_stream(OTHER_TAG_CONTENT), reparse_point(tag=0x9000001A),
            ),
            "index": (len(INDEX_CONTENT), wof_stream(INDEX_CONTENT), reparse_point()),
        },
    )


@pytest.fixture
def extract(e01, case_context, evidence_db, tmp_path):
    fs = PyEwfTskFS([e01], partition_index=0)

    def run(names):
        for name, (address, size) in listed_rows(fs).items():
            if name.split(":")[0] not in names:
                continue
            folder = CACHE2 if name.startswith("index") else f"{CACHE2}/entries"
            add_to_file_list(
                evidence_db, case_context.evidence_id, f"{folder}/{name}", 0,
                inode=f"{address}-128-{4 if ':' in name else 2}", import_source="fls", size_bytes=size,
            )
        output_dir = tmp_path / "output"
        ok = CacheFirefoxExtractor().run_extraction(fs, output_dir, {
            "evidence_id": case_context.evidence_id,
            "evidence_label": case_context.evidence_label,
            "case_root": case_context.case_dir,
            "case_db_path": case_context.case_db_path,
            "run_id": RUN_ID,
            "evidence_conn": evidence_db,
        }, mock_callbacks())
        manifest = json.loads((output_dir / RUN_ID / "manifest.json").read_text())
        return ok, manifest, {e["source_path"].rsplit("/", 1)[1]: e for e in manifest["files"]}, output_dir / RUN_ID

    yield run
    fs.close()


def test_compressed_files_have_their_content_and_the_other_is_read_with_icat(extract):
    ok, manifest, entries, run_dir = extract({PLAIN, PACKED, "index"})

    assert ok is True
    assert (manifest["status"], manifest["extraction_mode"]) == ("ok", "icat")
    assert set(entries) == {PLAIN, PACKED, "index"}
    for name, content in ((PLAIN, PLAIN_CONTENT), (PACKED, PACKED_CONTENT), ("index", INDEX_CONTENT)):
        assert (run_dir / entries[name]["extracted_path"]).read_bytes() == content, name
        assert entries[name]["sha256"] == hashlib.sha256(content).hexdigest()
    assert entries[PLAIN]["icat"]["exit_code"] == 0
    assert "stored_as" not in entries[PLAIN]
    for name in (PACKED, "index"):
        assert (entries[name]["read_by"], entries[name]["stored_as"]) == ("metadata_address", "wof_xpress4k")
        assert "icat" not in entries[name]


def test_compressed_file_that_cannot_be_read_is_a_failed_copy(extract):
    ok, manifest, entries, run_dir = extract({PLAIN, BROKEN})

    assert ok is True
    assert manifest["status"] == "partial"
    assert entries[BROKEN]["success"] is False
    assert "algorithm" in entries[BROKEN]["error"]
    assert not (run_dir / BROKEN).exists()
    assert (run_dir / entries[PLAIN]["extracted_path"]).read_bytes() == PLAIN_CONTENT


def test_stream_of_a_file_without_the_reparse_point_of_wof_is_copied(extract):
    """The file reads as zeros and nothing decompresses it: the run is not
    ``ok``, and the only place with the data is in the run folder."""
    _, manifest, entries, run_dir = extract({PLAIN, OTHER_TAG})

    stream = f"{OTHER_TAG}:WofCompressedData"
    assert manifest["status"] == "partial"
    assert set(entries) == {PLAIN, OTHER_TAG, stream}
    assert "stored_as" not in entries[OTHER_TAG]
    assert (run_dir / entries[stream]["extracted_path"]).read_bytes() == wof_stream(OTHER_TAG_CONTENT)
    assert any("may be zeros" in note for note in manifest["notes"])
