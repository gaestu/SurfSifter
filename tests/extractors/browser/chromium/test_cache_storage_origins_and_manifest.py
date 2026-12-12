"""Chromium Cache: the CacheStorage origin search and what the manifest records (#162).

- Each CacheStorage origin folder is searched once per call, in sorted
  order, although every pattern comes in a relative and an absolute form;
  a search below an origin that fails does not stop its other searches, and
  the origin gets one note.
- Every file entry names the kind of cache it comes from (``cache_type``:
  ``disk_cache`` or ``cache_storage``), on the concurrent and the sequential
  path and in a resumed run; the config records the sources searched.
- A resumed run of an earlier version whose hash mode this version does not
  have (``disabled``) continues with ``ingestion``, with a warning and a note.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from extractors.browser.chromium._patterns import get_patterns
from extractors.browser.chromium.cache import extractor as cache_module
from extractors.browser.chromium.cache._discovery import (
    CACHE_STORAGE_FILE_PATTERNS,
    cache_storage_origin_patterns,
    discover_cache_storage_directories,
)
from extractors.browser.chromium.cache.extractor import CacheSimpleExtractor
from tests.fixtures.browser_search_limit import search_only
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    PartitionFS,
    add_to_file_list,
    make_partition_roots,
    mock_callbacks,
    patch_open_ewf_partition,
    write_file,
)

PROFILE = "Users/alice/AppData/Local/Google/Chrome/User Data/Default"
CACHE_STORAGE = f"{PROFILE}/Service Worker/CacheStorage"
DISK_CACHE = f"{PROFILE}/Cache/Cache_Data"
DISK_CACHE_FILES = ("index", "data_0", "f_000001")
CACHE_ID = "7f6e5d4c-cache"
STORAGE_FILES = ("index", "0123456789abcdef_0", "f_000002", "index-dir/the-real-index")
# Created out of order on purpose
ORIGINS = ("bbb", "aaa", "ccc")


class RecordingFS(PartitionFS):
    """A partition that records its searches; a search whose pattern holds
    every part of ``fail_on`` raises."""

    def __init__(self, root: Path, fail_on=()) -> None:
        super().__init__(root, 1)
        self.fail_on = tuple(fail_on)
        self.searches: list[str] = []

    def iter_paths(self, glob_pattern: str):
        self.searches.append(glob_pattern)
        if self.fail_on and all(part in glob_pattern for part in self.fail_on):
            raise OSError("bad sector")
        return super().iter_paths(glob_pattern)


def storage_partition(tmp_path: Path) -> Path:
    root = tmp_path / "p1"
    for origin in ORIGINS:
        for name in STORAGE_FILES:
            write_file(root, f"{CACHE_STORAGE}/{origin}/{CACHE_ID}/{name}", b"x")
    return root


def discover(fs, failures=None):
    patterns = cache_storage_origin_patterns(get_patterns("chrome", "cache_storage"))
    return discover_cache_storage_directories(fs, "chrome", patterns, mock_callbacks(), failures)


def origin_of_search(pattern: str):
    """The origin folder a search below an origin is made in, or None."""
    for origin in ORIGINS:
        if f"/CacheStorage/{origin}/" in pattern:
            return origin
    return None


class TestOriginSearch:
    def test_each_origin_is_searched_once_in_sorted_order(self, tmp_path):
        # Every pattern of the artifact comes in a relative and an absolute form
        patterns = cache_storage_origin_patterns(get_patterns("chrome", "cache_storage"))
        assert any(p.startswith("/") for p in patterns) and any(not p.startswith("/") for p in patterns)
        fs = RecordingFS(storage_partition(tmp_path))

        found = discover(fs)

        below_origins = [p for p in fs.searches if origin_of_search(p)]
        # Two searches per file pattern ({cache}/{file}, {cache}/*/{file}), each once
        assert len(below_origins) == len(set(below_origins)) == len(ORIGINS) * 2 * len(CACHE_STORAGE_FILE_PATTERNS)
        order = list(dict.fromkeys(origin_of_search(p) for p in below_origins))
        assert order == sorted(ORIGINS)
        # The real index is a folder of its own (index-dir), next to its cache
        assert [d["path"] for d in found] == [
            f"{CACHE_STORAGE}/{o}/{CACHE_ID}{sub}" for o in sorted(ORIGINS) for sub in ("", "/index-dir")
        ]

    def test_a_failed_search_keeps_the_other_files_of_the_origin(self, tmp_path):
        """Both searches for f_* below aaa fail: aaa keeps its other files and
        has one note; bbb and ccc are complete."""
        fs = RecordingFS(storage_partition(tmp_path), fail_on=("/CacheStorage/aaa/", "/f_*"))
        failures: list[str] = []

        found = discover(fs, failures)

        files = sorted(f["path"] for d in found for f in d["files"])
        assert files == sorted(
            f"{CACHE_STORAGE}/{origin}/{CACHE_ID}/{name}"
            for origin in ORIGINS for name in STORAGE_FILES
            if not (origin == "aaa" and name.startswith("f_"))
        )
        assert failures == [
            f"Service Worker CacheStorage: the origin folder '{CACHE_STORAGE}/aaa' could not be "
            "searched: bad sector (and 1 more failed searches)"
        ]


# ---------------------------------------------------------------------------
# Runs: cache_type of the file entries, the sources searched, a resumed run
# ---------------------------------------------------------------------------


@pytest.fixture
def chrome_only(monkeypatch):
    search_only(monkeypatch, "cache_simple", ("chrome",))


def add_both_kinds(conn, evidence_id: int, root: Path) -> dict:
    """A disk cache and one CacheStorage cache; returns source path -> cache_type."""
    kinds = {}
    for folder, names, kind in (
        (DISK_CACHE, DISK_CACHE_FILES, "disk_cache"),
        (f"{CACHE_STORAGE}/aaa/{CACHE_ID}", STORAGE_FILES, "cache_storage"),
    ):
        for name in names:
            write_file(root, f"{folder}/{name}", f"{folder}/{name}".encode())
            add_to_file_list(conn, evidence_id, f"/{folder}/{name}", 1)
            kinds[f"{folder}/{name}"] = kind
    return kinds


def run(fs, output_dir: Path, evidence_db, case_context, callbacks=None):
    callbacks = callbacks or mock_callbacks()
    ok = CacheSimpleExtractor().run_extraction(
        fs, output_dir, {"evidence_conn": evidence_db, "evidence_id": case_context.evidence_id}, callbacks,
    )
    manifest = json.loads(next(output_dir.glob("*/manifest.json")).read_text())
    return ok, manifest, callbacks


@pytest.mark.parametrize("path", ["sequential", "concurrent"])
def test_every_file_entry_names_its_kind_of_cache(
    path, chrome_only, tmp_path, evidence_db, case_context, monkeypatch
):
    roots = make_partition_roots(tmp_path, 1)
    kinds = add_both_kinds(evidence_db, case_context.evidence_id, roots[1])
    if path == "concurrent":
        patch_open_ewf_partition(monkeypatch, roots)
        fs = PartitionFS(roots[1], 1, EWF_PATHS)
    else:
        fs = PartitionFS(roots[1], 1)

    ok, manifest, _ = run(fs, tmp_path / "output", evidence_db, case_context)

    assert ok is True
    assert {e["source_path"].lstrip("/"): e["cache_type"] for e in manifest["files"]} == kinds
    assert manifest["config"] == {"browsers": ["chrome"], "cache_sources": ["disk_cache", "cache_storage"]}


def test_resumed_run_with_hash_mode_disabled_continues_with_ingestion(
    chrome_only, tmp_path, evidence_db, case_context, monkeypatch
):
    """An earlier version could copy without hashes; the resumed run
    continues with "ingestion", so the ingestion hashes every file."""
    root = tmp_path / "p1"
    kinds = add_both_kinds(evidence_db, case_context.evidence_id, root)
    run_dir = tmp_path / "output" / "20260101T000000_resumed"
    run_dir.mkdir(parents=True)
    # The entry of a version before #162: no cache_type, no hashes
    copied_before = f"{DISK_CACHE}/index"
    (run_dir / "manifest.partial.json").write_text(json.dumps({
        "run_id": run_dir.name,
        "status": "in_progress",
        "hash_mode": "disabled",
        "files": [{"source_path": copied_before, "partition_index": 1}],
        "statistics": {
            "cache_files_discovered": 1, "cache_files_copied": 1,
            "cache_files_skipped": 0, "cache_files_failed": 0, "bytes_copied": 5,
        },
    }))
    monkeypatch.setattr(
        CacheSimpleExtractor, "_prompt_resume_action",
        lambda self, info: cache_module.ResumeAction.CONTINUE,
    )

    ok, manifest, callbacks = run(PartitionFS(root, 1), tmp_path / "output", evidence_db, case_context)

    assert ok is True
    assert manifest["hash_mode"] == "ingestion"
    notes = [n for n in manifest["notes"] if "hash mode 'disabled'" in n]
    assert len(notes) == 1
    assert "continues with 'ingestion'" in notes[0]
    assert (notes[0], "warning") in [c.args for c in callbacks.on_log.call_args_list]
    # The files of this run name their kind; the entry of the earlier run is kept as it was
    entries = {e["source_path"]: e for e in manifest["files"]}
    assert entries[copied_before] == {"source_path": copied_before, "partition_index": 1}
    assert {
        source.lstrip("/"): e["cache_type"] for source, e in entries.items() if source != copied_before
    } == {path: kind for path, kind in kinds.items() if path != copied_before}
