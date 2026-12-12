"""Chromium Cache searches Service Worker CacheStorage of every browser (#162).

CacheStorage was off by default and its paths came from the legacy
``browser_patterns`` (Chrome, Edge, Brave, Opera only). Since #162 every run
searches it, with the paths of the artifact ``cache_storage`` of
``chromium/_patterns``: every key of ``CHROMIUM_BROWSERS`` (channels, Opera
GX, the browsers of #13) in both layouts where a browser has both, and below
the embedded Chromium roots (WebView2 ``.../EBWebView/Default/...`` and a
flat CEF root). ``index-dir/the-real-index`` of a cache is copied; the list
of the caches of an origin (``CacheStorage/<origin>/index.txt``) is not.

A CacheStorage search that fails is a warning of the run, a note of the
manifest and makes the run ``partial``; the disk cache is copied all the same.

The run config holds the run context only. The tests of
``TestOptionsOfTheRemovedDialogAreIgnored`` pass the keys of the removed
Configure dialog on purpose, to prove that they change nothing.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from extractors.browser.chromium._embedded_discovery import get_embedded_root_paths
from extractors.browser.chromium._patterns import get_all_browsers
from extractors.browser.chromium.cache._discovery import discover_cache_directories
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.fixtures.file_list_discovery import (
    PartitionFS,
    add_to_file_list,
    mock_callbacks,
    write_file,
)
from tests.fixtures.tsk_stand_in import tsk_fs

ORIGIN = "0a1b2c3d4e5f60718293a4b5c6d7e8f9a0b1c2d3"
CACHE_ID = "7f6e5d4c-3b2a-1908-a7b6-c5d4e3f2a1b0"
# Files of one cache: the simple cache, its index and the real index
CACHE_FILES = ("index", "0123456789abcdef_0", "index-dir/the-real-index")

# Profile folder -> browser it is found as. Each on a partition of its own.
WEBVIEW2_ROOT = "Users/alice/AppData/Local/ExampleApp/EBWebView"
CEF_ROOT = "ProgramData/OtherApp/cache"
PROFILES = {
    # A channel
    "Users/alice/AppData/Local/Google/Chrome Beta/User Data/Default": "chrome_beta",
    # Opera GX in its flat layout (the profile in the root)
    "Users/alice/AppData/Roaming/Opera Software/Opera GX Stable": "opera_gx",
    # A browser added by #13
    "Users/alice/AppData/Local/Vivaldi/User Data/Profile 1": "vivaldi",
    # An embedded root: WebView2 with a Default profile, CEF flat
    f"{WEBVIEW2_ROOT}/Default": "chromium_embedded",
    CEF_ROOT: "chromium_embedded",
}
# Two signal files make a folder an embedded Chromium root
EMBEDDED_SIGNALS = {
    WEBVIEW2_ROOT: [f"{WEBVIEW2_ROOT}/Default/History", f"{WEBVIEW2_ROOT}/Default/Network/Cookies"],
    CEF_ROOT: [f"{CEF_ROOT}/History", f"{CEF_ROOT}/Cookies"],
}


def cache_folder(profile: str) -> str:
    return f"{profile}/Service Worker/CacheStorage/{ORIGIN}/{CACHE_ID}"


def cache_paths(profile: str) -> list[str]:
    return [f"{cache_folder(profile)}/{name}" for name in CACHE_FILES]


def origin_list(profile: str) -> str:
    """The list of the caches of an origin: not copied."""
    return f"{profile}/Service Worker/CacheStorage/{ORIGIN}/index.txt"


def content(path: str) -> bytes:
    return f"content of {path}".encode()


def add(conn, evidence_id: int, root: Path, path: str, partition_index: int) -> None:
    write_file(root, path, content(path))
    add_to_file_list(conn, evidence_id, f"/{path}", partition_index)


@pytest.fixture
def evidence(tmp_path, evidence_db, case_context):
    """One partition per profile (directories p1..p5), all in the file list.

    Returns partition index -> (root folder, profile, browser).
    """
    partitions = {}
    for index, (profile, browser) in enumerate(PROFILES.items(), start=1):
        root = tmp_path / f"p{index}"
        root.mkdir()
        for path in cache_paths(profile) + [origin_list(profile)]:
            add(evidence_db, case_context.evidence_id, root, path, index)
        for embedded_root, signals in EMBEDDED_SIGNALS.items():
            if profile.startswith(embedded_root):
                for path in signals:
                    add(evidence_db, case_context.evidence_id, root, path, index)
        partitions[index] = (root, profile, browser)
    return partitions


def discover_partitions(evidence_db, case_context, paths_by_partition=None, roots=None):
    """The file list search of a run: every browser."""
    return CacheSimpleExtractor()._discover_cache_partitions(
        evidence_db, case_context.evidence_id, get_all_browsers(),
        paths_by_partition=paths_by_partition,
        embedded_roots_found=roots if roots is not None else [],
    )


# ---------------------------------------------------------------------------
# The file list search
# ---------------------------------------------------------------------------


class TestFileListSearch:
    def test_every_cache_storage_folder_gives_its_partition_and_files(
        self, evidence, evidence_db, case_context
    ):
        paths_by_partition = {}
        roots = []

        partitions = discover_partitions(evidence_db, case_context, paths_by_partition, roots)

        assert partitions == sorted(evidence)
        for index, (_root, profile, _browser) in evidence.items():
            found = {path.lstrip("/") for path in paths_by_partition[index]}
            # index-dir/the-real-index counts, CacheStorage/<origin>/index.txt does not
            assert found == set(cache_paths(profile)), profile
        assert sorted(root.root_path.lstrip("/") for root in roots) == sorted(EMBEDDED_SIGNALS)

    @pytest.mark.parametrize("profile", list(PROFILES), ids=list(PROFILES.values()))
    def test_the_real_index_alone_selects_the_partition(self, profile, evidence_db, case_context):
        add_to_file_list(
            evidence_db, case_context.evidence_id, f"/{cache_folder(profile)}/index-dir/the-real-index", 3
        )
        for embedded_root, signals in EMBEDDED_SIGNALS.items():
            if profile.startswith(embedded_root):
                for path in signals:
                    add_to_file_list(evidence_db, case_context.evidence_id, f"/{path}", 3)

        assert discover_partitions(evidence_db, case_context) == [3]

    @pytest.mark.parametrize("profile", list(PROFILES), ids=list(PROFILES.values()))
    def test_the_list_of_caches_of_an_origin_alone_selects_nothing(self, profile, evidence_db, case_context):
        """CacheStorage/<origin>/index.txt is not copied (noted in #162)."""
        add_to_file_list(evidence_db, case_context.evidence_id, f"/{origin_list(profile)}", 3)

        paths_by_partition = {}

        assert discover_partitions(evidence_db, case_context, paths_by_partition) == []
        assert paths_by_partition == {}


# ---------------------------------------------------------------------------
# The search on the partition
# ---------------------------------------------------------------------------


class TestSearchOnThePartition:
    def test_every_cache_storage_folder_is_found_with_its_browser(
        self, evidence, evidence_db, case_context
    ):
        """On the search code of an image (``PyEwfTskFS``). The search of a
        folder (``MountedFS``) is run by the runs below; on a folder it takes
        about ten seconds per partition with every browser (the speed on a
        folder is not part of #162)."""
        roots = []
        discover_partitions(evidence_db, case_context, roots=roots)

        for index, (root, profile, browser) in evidence.items():
            dirs = discover_cache_directories(
                tsk_fs(root), get_all_browsers(), mock_callbacks(),
                embedded_roots=get_embedded_root_paths(roots, partition_index=index),
            )

            found = {
                (f["path"].lstrip("/"), d["browser"], d["cache_type"])
                for d in dirs for f in d["files"]
            }
            assert found == {(path, browser, "cache_storage") for path in cache_paths(profile)}, profile


# ---------------------------------------------------------------------------
# A whole run
# ---------------------------------------------------------------------------


def run(fs, output_dir: Path, evidence_db, case_context, callbacks=None, **ignored_options):
    callbacks = callbacks or mock_callbacks()
    ok = CacheSimpleExtractor().run_extraction(
        fs, output_dir,
        {"evidence_conn": evidence_db, "evidence_id": case_context.evidence_id, **ignored_options},
        callbacks,
    )
    manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
    return ok, manifest, callbacks


def copied(manifest: dict, output_dir: Path) -> dict:
    """Source path -> (browser, content of the copy) of every file of the manifest."""
    return {
        entry["source_path"].lstrip("/"): (entry["browser"], (output_dir / entry["extracted_path"]).read_bytes())
        for entry in manifest["files"]
    }


CHROME = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
EDGE_DISK_CACHE = "Users/alice/AppData/Local/Microsoft/Edge/User Data/Default/Cache/Cache_Data"
DISK_CACHE_FILES = ("index", "data_0", "f_000001")
VIVALDI = "Users/alice/AppData/Local/Vivaldi/User Data/Default"


class TestRun:
    def test_the_real_index_is_copied_and_listed(self, tmp_path, evidence_db, case_context):
        root = tmp_path / "p1"
        for path in cache_paths(CHROME) + [origin_list(CHROME)]:
            add(evidence_db, case_context.evidence_id, root, path, 1)
        output_dir = tmp_path / "output"

        ok, manifest, _ = run(PartitionFS(root, 1), output_dir, evidence_db, case_context)

        assert ok is True
        assert manifest["status"] == "ok"
        assert copied(manifest, output_dir) == {
            path: ("chrome", content(path)) for path in cache_paths(CHROME)
        }
        assert f"{cache_folder(CHROME)}/index-dir/the-real-index" in copied(manifest, output_dir)


class TestOptionsOfTheRemovedDialogAreIgnored:
    """The keys of the removed Configure dialog are passed on purpose: a run
    takes every browser, the disk cache and CacheStorage, and hashes at
    extraction, whatever they say (#162)."""

    def test_every_browser_cache_storage_and_hashes_at_extraction(
        self, tmp_path, evidence_db, case_context
    ):
        root = tmp_path / "p1"
        disk_cache = [f"{EDGE_DISK_CACHE}/{name}" for name in DISK_CACHE_FILES]
        for path in disk_cache + cache_paths(VIVALDI):
            add(evidence_db, case_context.evidence_id, root, path, 1)
        output_dir = tmp_path / "output"

        ok, manifest, _ = run(
            PartitionFS(root, 1), output_dir, evidence_db, case_context,
            browsers=["chrome"],
            selected_browsers=["chrome"],
            include_cache_storage=False,
            include_disk_cache=False,
            hash_mode="disabled",
            worker_count=1,
            resume_enabled=False,
        )

        assert ok is True
        assert manifest["status"] == "ok"
        assert manifest["hash_mode"] == "extraction"
        assert copied(manifest, output_dir) == {
            **{path: ("edge", content(path)) for path in disk_cache},
            **{path: ("vivaldi", content(path)) for path in cache_paths(VIVALDI)},
        }
        for entry in manifest["files"]:
            data = content(entry["source_path"].lstrip("/"))
            assert entry["md5"] == hashlib.md5(data).hexdigest()
            assert entry["sha256"] == hashlib.sha256(data).hexdigest()
        assert "chrome" in manifest["config"]["browsers"]
        assert set(manifest["config"]["browsers"]) == set(get_all_browsers())


# ---------------------------------------------------------------------------
# A CacheStorage search that fails
# ---------------------------------------------------------------------------


class FailingSearchFS(PartitionFS):
    """A partition on which a search whose pattern contains ``fail_on`` raises."""

    def __init__(self, root: Path, partition_index: int, fail_on: str) -> None:
        super().__init__(root, partition_index)
        self.fail_on = fail_on

    def iter_paths(self, glob_pattern: str):
        if self.fail_on in glob_pattern:
            raise OSError("bad sector")
        return super().iter_paths(glob_pattern)


class TestFailedCacheStorageSearch:
    @pytest.mark.parametrize("fail_on, what", [
        # The search for the origin folders of a CacheStorage folder
        ("Chrome/User Data/Default/Service Worker/CacheStorage/*", "the pattern '"),
        # The search below one origin folder
        (f"CacheStorage/{ORIGIN}/", "the origin folder '"),
    ], ids=["pattern", "origin-folder"])
    def test_run_is_partial_with_a_note_and_the_disk_cache_is_copied(
        self, fail_on, what, tmp_path, evidence_db, case_context
    ):
        root = tmp_path / "p1"
        disk_cache = [f"{CHROME}/Cache/Cache_Data/{name}" for name in DISK_CACHE_FILES]
        for path in disk_cache + cache_paths(CHROME):
            add(evidence_db, case_context.evidence_id, root, path, 1)
        output_dir = tmp_path / "output"
        fs = FailingSearchFS(root, 1, fail_on)
        callbacks = mock_callbacks()

        ok, manifest, callbacks = run(fs, output_dir, evidence_db, case_context, callbacks)

        assert ok is True
        assert manifest["status"] == "partial"
        notes = [n for n in manifest["notes"] if n.startswith("Service Worker CacheStorage: ")]
        assert len(notes) >= 1
        for note in notes:
            assert what in note
            assert "could not be searched: bad sector" in note
            assert note.endswith("(partition 1)")
        warnings = [c.args[0] for c in callbacks.on_log.call_args_list if c.args[1:] == ("warning",)]
        assert set(notes) <= set(warnings)
        # The disk cache is copied all the same; no CacheStorage file was found
        assert copied(manifest, output_dir) == {path: ("chrome", content(path)) for path in disk_cache}


# ---------------------------------------------------------------------------
# The hash of a run of an earlier version
# ---------------------------------------------------------------------------


def test_ingestion_of_a_run_with_hash_mode_ingestion_computes_the_hashes(
    tmp_path, evidence_db, case_context, monkeypatch
):
    """An output written by a version that had "During Ingestion" (before
    #162) still gets its hashes: the ingestion reads the mode of the run from
    its manifest."""
    from tests.extractors.reingest_fixtures import FIXTURES, RUN_ID

    output_dir = tmp_path / "cache_simple"
    output_dir.mkdir()
    FIXTURES["cache_simple"].build(output_dir, monkeypatch)
    manifest_path = output_dir / RUN_ID / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["hash_mode"] = "ingestion"
    for entry in manifest["files"]:
        entry.pop("md5", None)
        entry.pop("sha256", None)
    manifest_path.write_text(json.dumps(manifest))

    CacheSimpleExtractor().run_ingestion(
        output_dir, evidence_db, case_context.evidence_id,
        {"evidence_label": case_context.evidence_label}, mock_callbacks(),
    )

    hashed = json.loads(manifest_path.read_text())
    assert hashed["hash_mode"] == "extraction"
    assert hashed["files"]
    for entry in hashed["files"]:
        data = (output_dir / entry["extracted_path"]).read_bytes()
        assert entry["md5"] == hashlib.md5(data).hexdigest(), entry["extracted_path"]
        assert entry["sha256"] == hashlib.sha256(data).hexdigest(), entry["extracted_path"]
