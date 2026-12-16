"""Tests for embedded Chromium root discovery."""

import random
import re
import sqlite3
from unittest.mock import Mock

import pytest

from extractors._shared.file_list_discovery import (
    FileListDiscoveryResult,
    FileListMatch,
    FileListQueryError,
    discover_from_file_list,
    glob_to_sql_like,
)
from tests.fixtures.file_list_discovery import QueryRecorder
from extractors.browser.chromium import _embedded_discovery as embedded
from extractors.browser.chromium._embedded_discovery import (
    _DIRECTORY_ARTIFACTS,
    EmbeddedRoot,
    _dedupe_patterns,
    _detect_signal,
    _extract_profile_root,
    _like_regex_source,
    _merge_discovery_results,
    discover_artifacts_with_embedded_roots,
    discover_embedded_roots,
    EmbeddedRootPathIndex,
    get_embedded_root_paths,
)
from extractors.browser.chromium._patterns import (
    CHROMIUM_ARTIFACTS,
    EmbeddedRootPaths,
    get_root_relative_patterns,
    normalize_root_path,
)


@pytest.fixture
def evidence_db(tmp_path):
    db_path = tmp_path / "embedded.sqlite"
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE file_list (
            id INTEGER PRIMARY KEY,
            evidence_id INTEGER NOT NULL,
            file_path TEXT,
            file_name TEXT,
            extension TEXT,
            size_bytes INTEGER,
            inode INTEGER,
            deleted INTEGER DEFAULT 0,
            metadata TEXT,
            partition_index INTEGER,
            import_source TEXT
        )
        """
    )
    conn.commit()
    yield conn
    conn.close()


def _insert_rows(conn: sqlite3.Connection, rows):
    conn.executemany(
        """
        INSERT INTO file_list
        (evidence_id, file_path, file_name, extension, size_bytes, inode, deleted, partition_index)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.commit()


def test_discover_embedded_roots_positive_and_partitioned(evidence_db):
    evidence_id = 1
    rows = [
        # Embedded root (partition 2): at least two distinct signals.
        (evidence_id, "ProgramData/SomeApp/User Data/Default/Network/Cookies", "Cookies", "", 1, 101, 0, 2),
        (evidence_id, "ProgramData/SomeApp/User Data/Default/History", "History", "", 1, 102, 0, 2),
        (evidence_id, "ProgramData/SomeApp/User Data/Default/Local Storage/leveldb/000003.log", "000003.log", ".log", 1, 103, 0, 2),
        # Different embedded root on another partition.
        (evidence_id, "Users/Bob/AppData/Roaming/FooBrowser/User Data/Default/History", "History", "", 1, 201, 0, 3),
        (evidence_id, "Users/Bob/AppData/Roaming/FooBrowser/User Data/Default/Cookies", "Cookies", "", 1, 202, 0, 3),
    ]
    _insert_rows(evidence_db, rows)

    roots = discover_embedded_roots(evidence_db, evidence_id)

    assert len(roots) == 2
    assert any(root.root_path == "ProgramData/SomeApp/User Data" and root.partition_index == 2 for root in roots)
    assert any(root.root_path == "Users/Bob/AppData/Roaming/FooBrowser/User Data" and root.partition_index == 3 for root in roots)


def test_rejects_single_signal_and_known_browser_roots(evidence_db):
    evidence_id = 1
    rows = [
        # Single-signal app candidate (should be rejected).
        (evidence_id, "ProgramData/SingleSignal/User Data/Default/History", "History", "", 1, 301, 0, 2),
        # Known Chrome root (should be excluded).
        (evidence_id, "Users/Alice/AppData/Local/Google/Chrome/User Data/Default/History", "History", "", 1, 401, 0, 2),
        (evidence_id, "Users/Alice/AppData/Local/Google/Chrome/User Data/Default/Cookies", "Cookies", "", 1, 402, 0, 2),
    ]
    _insert_rows(evidence_db, rows)

    roots = discover_embedded_roots(evidence_db, evidence_id)
    assert roots == []


def test_discovery_scopes_embedded_patterns_per_partition(evidence_db):
    evidence_id = 1
    rows = [
        # Partition 2 qualifies as embedded root.
        (evidence_id, "ProgramData/ScopedApp/User Data/Default/History", "History", "", 1, 501, 0, 2),
        (evidence_id, "ProgramData/ScopedApp/User Data/Default/Cookies", "Cookies", "", 1, 502, 0, 2),
        # Same-looking path on partition 0 but only one signal.
        (evidence_id, "ProgramData/ScopedApp/User Data/Default/Cookies", "Cookies", "", 1, 601, 0, 0),
    ]
    _insert_rows(evidence_db, rows)

    result, roots = discover_artifacts_with_embedded_roots(
        evidence_db,
        evidence_id,
        artifact="cookies",
        filename_patterns=["Cookies"],
        path_patterns=["%Google%Chrome%"],  # intentionally excludes embedded path
    )

    assert roots
    assert get_embedded_root_paths(roots, partition_index=2) == ["ProgramData/ScopedApp/User Data"]
    assert result.matches_by_partition.get(2)
    assert result.matches_by_partition.get(0) is None


# ---------------------------------------------------------------------------
# Signal detection unit tests
# ---------------------------------------------------------------------------

class TestDetectSignal:
    """Unit tests for _detect_signal."""

    def test_visited_links_by_path(self):
        assert _detect_signal("/Application/cache/Visited Links", "Visited Links") == "visited_links"

    def test_visited_links_by_filename(self):
        assert _detect_signal("/some/path/Visited Links", "Visited Links") == "visited_links"

    def test_old_localstorage_by_path(self):
        assert _detect_signal(
            "/Application/cache/Local Storage/https_example.net_0.localstorage",
            "https_example.net_0.localstorage",
        ) == "local_storage"

    def test_modern_localstorage_still_works(self):
        assert _detect_signal(
            "/App/User Data/Default/Local Storage/leveldb/000003.log",
            "000003.log",
        ) == "local_storage"

    def test_cache_index(self):
        assert _detect_signal("/App/Default/Cache/index", "index") == "cache"

    def test_cookies(self):
        assert _detect_signal("/App/Default/Cookies", "Cookies") == "cookies"

    def test_network_cookies(self):
        assert _detect_signal("/App/Default/Network/Cookies", "Cookies") == "cookies"

    def test_unrelated_file_returns_none(self):
        assert _detect_signal("/some/random/file.txt", "file.txt") is None


# ---------------------------------------------------------------------------
# Profile root extraction unit tests
# ---------------------------------------------------------------------------

class TestExtractProfileRoot:
    """Unit tests for _extract_profile_root."""

    def test_cache_strips_only_index(self):
        """Cache signal should strip /index, not /cache/index — supports flat CefSharp layouts."""
        root = _extract_profile_root("/Application/cache/index", "cache")
        assert root == "/Application/cache"

    def test_cache_standard_layout(self):
        """Standard Cache/index still yields parent of the Cache/ directory."""
        root = _extract_profile_root("/App/User Data/Default/Cache/index", "cache")
        assert root == "/App/User Data/Default/Cache"

    def test_cache_cache_data_index(self):
        """Cache_Data/index (modern simple cache) strip to parent of Cache_Data."""
        root = _extract_profile_root("/App/Default/Cache/Cache_Data/index", "cache")
        assert root == "/App/Default/Cache/Cache_Data"

    def test_visited_links(self):
        root = _extract_profile_root("/Application/cache/Visited Links", "visited_links")
        assert root == "/Application/cache"

    def test_old_localstorage(self):
        root = _extract_profile_root(
            "/Application/cache/Local Storage/https_example.net_0.localstorage",
            "local_storage",
        )
        assert root == "/Application/cache"

    def test_modern_localstorage_leveldb(self):
        root = _extract_profile_root(
            "/App/User Data/Default/Local Storage/leveldb/000003.log",
            "local_storage",
        )
        assert root == "/App/User Data/Default"


# ---------------------------------------------------------------------------
# CefSharp flat layout integration test (Application-style)
# ---------------------------------------------------------------------------

def test_cefsharp_flat_layout_discovered(evidence_db):
    """
    CefSharp/CEF flat layout: blockfile cache data, Cookies, Visited Links,
    and old-format Local Storage all live directly under the same directory.
    The directory may be named 'cache' which previously confused root extraction.
    """
    evidence_id = 1
    rows = [
        # Application CefSharp layout: everything under /Application/cache/
        (evidence_id, "/Application/cache/Cookies", "Cookies", "", 1024, 10, 0, 0),
        (evidence_id, "/Application/cache/Visited Links", "Visited Links", "", 512, 11, 0, 0),
        (evidence_id, "/Application/cache/Local Storage/https_example.net_0.localstorage", "https_example.net_0.localstorage", ".localstorage", 256, 12, 0, 0),
        (evidence_id, "/Application/cache/index", "index", "", 256, 13, 0, 0),
        (evidence_id, "/Application/cache/data_0", "data_0", "", 4096, 14, 0, 0),
        (evidence_id, "/Application/cache/data_1", "data_1", "", 4096, 15, 0, 0),
        (evidence_id, "/Application/cache/data_2", "data_2", "", 4096, 16, 0, 0),
        (evidence_id, "/Application/cache/data_3", "data_3", "", 4096, 17, 0, 0),
    ]
    _insert_rows(evidence_db, rows)

    roots = discover_embedded_roots(evidence_db, evidence_id)

    assert len(roots) == 1
    root = roots[0]
    assert root.root_path == "/Application/cache"
    assert root.partition_index == 0
    # Must have at least cookies + visited_links (possibly also cache, local_storage)
    assert "cookies" in root.signals
    assert "visited_links" in root.signals
    assert root.signal_count >= 2


def test_cefsharp_flat_layout_cookies_plus_visited_links_only(evidence_db):
    """Minimal CefSharp root: just Cookies + Visited Links suffices for acceptance."""
    evidence_id = 1
    rows = [
        (evidence_id, "/SomeApp/data/Cookies", "Cookies", "", 1024, 20, 0, 1),
        (evidence_id, "/SomeApp/data/Visited Links", "Visited Links", "", 512, 21, 0, 1),
    ]
    _insert_rows(evidence_db, rows)

    roots = discover_embedded_roots(evidence_db, evidence_id)

    assert len(roots) == 1
    assert roots[0].root_path == "/SomeApp/data"
    assert set(roots[0].signals) == {"cookies", "visited_links"}


def test_standard_embedded_unchanged_after_cache_fix(evidence_db):
    """
    Standard embedded layout (EBWebView-style with Default/ profile subfolder)
    must still be discovered correctly after cache root extraction changes.
    """
    evidence_id = 1
    rows = [
        (evidence_id, "/AppData/Local/SomeApp/EBWebView/Default/History", "History", "", 1, 30, 0, 0),
        (evidence_id, "/AppData/Local/SomeApp/EBWebView/Default/Cookies", "Cookies", "", 1, 31, 0, 0),
        (evidence_id, "/AppData/Local/SomeApp/EBWebView/Default/Cache/index", "index", "", 1, 32, 0, 0),
    ]
    _insert_rows(evidence_db, rows)

    roots = discover_embedded_roots(evidence_db, evidence_id)

    # History + Cookies cluster at /AppData/Local/SomeApp/EBWebView
    # Cache now sits at .../Default/Cache (1 signal) — harmless extra root, rejected
    ebwebview_roots = [r for r in roots if "EBWebView" in r.root_path and r.signal_count >= 2]
    assert len(ebwebview_roots) == 1
    assert ebwebview_roots[0].root_path == "/AppData/Local/SomeApp/EBWebView"
    assert "cookies" in ebwebview_roots[0].signals
    assert "history" in ebwebview_roots[0].signals


def test_merged_discovery_keeps_matches_and_notes():
    match = FileListMatch(file_path="/a/History", file_name="History", partition_index=1)
    found = FileListDiscoveryResult(
        matches_by_partition={1: [match]}, total_matches=1, partitions_with_matches=[1],
        notes=["first"],
    )
    other = FileListDiscoveryResult(notes=["second"])

    merged = _merge_discovery_results(found, other)

    assert merged.total_matches == 1
    assert merged.notes == ["first", "second"]


@pytest.mark.parametrize(
    "failing_query", [1, 2, 3], ids=["artifact-query", "root-query", "embedded-root-query"]
)
def test_failed_query_raises(evidence_db, failing_query):
    """Whichever query fails, the matches of the others are not returned (#97)."""
    _insert_rows(evidence_db, [
        (1, "/Users/a/AppData/Local/Google/Chrome/User Data/Default/History", "History", None, 1, 1, 0, 1),
        (1, "/ProgramData/App/User Data/Default/History", "History", None, 1, 2, 0, 1),
        (1, "/ProgramData/App/User Data/Default/Cookies", "Cookies", None, 1, 3, 0, 1),
    ])
    conn = QueryRecorder(evidence_db, fail_on_query=failing_query)

    with pytest.raises(FileListQueryError, match="database is locked"):
        discover_artifacts_with_embedded_roots(
            conn,
            1,
            artifact="history",
            filename_patterns=["History"],
            path_patterns=["%Chrome%User Data%"],
        )

    assert len(conn.queries) == failing_query


def test_discover_embedded_roots_raises_when_the_query_fails(evidence_db):
    """No roots found and a failed query are different results (#97)."""
    with pytest.raises(FileListQueryError, match="database is locked"):
        discover_embedded_roots(QueryRecorder(evidence_db, fail_on_query=1), 1)


def test_root_with_a_path_too_long_for_a_query_is_skipped(evidence_db):
    """An evidence path SQLite cannot use in a LIKE pattern drops that root, not the discovery."""
    long_root = "ProgramData/" + "_" * 25_000 + "/User Data"
    _insert_rows(evidence_db, [
        (1, f"{long_root}/Default/History", "History", "", 1, 701, 0, 2),
        (1, f"{long_root}/Default/Cookies", "Cookies", "", 1, 702, 0, 2),
        (1, "Users/a/AppData/Local/Google/Chrome/User Data/Default/Cookies", "Cookies", "", 1, 703, 0, 2),
    ])

    result, roots = discover_artifacts_with_embedded_roots(
        evidence_db,
        1,
        artifact="cookies",
        filename_patterns=["Cookies"],
        path_patterns=["%Google%Chrome%"],
    )

    assert [root.root_path for root in roots] == [long_root], "the root itself is still discovered"
    assert len(result.notes) == 1
    assert "too long" in result.notes[0]
    assert [m.file_path for m in result.get_all_matches()] == [
        "Users/a/AppData/Local/Google/Chrome/User Data/Default/Cookies"
    ]


# ---------------------------------------------------------------------------
# One file list search for all embedded roots (#100)
#
# Before #100, discover_artifacts_with_embedded_roots() ran one file list
# query per embedded root, each a full pass over the file list. Now one query
# returns the candidates of all roots, and each row is matched to its roots
# in Python. These tests check that the files found are the same as with one
# query per root (with partition and order, compared with a copy of the old
# search), that the regex standing in for SQLite LIKE matches exactly what
# LIKE ... ESCAPE '\\' matches, that the number of queries does not depend
# on the number of roots, that a root path is compared as text, and that the
# number of roots reaches the evidence log.
# ---------------------------------------------------------------------------

EVIDENCE_ID = 1
# Artifact query that does not match the files below the roots
CHROME_ONLY = ["%Google/Chrome/User Data/%"]


def _add(conn, path: str, partition_index: int = 1, deleted: int = 0) -> None:
    name = path.rsplit("/", 1)[-1]
    conn.execute(
        "INSERT INTO file_list (evidence_id, file_path, file_name, inode, deleted, partition_index) "
        "VALUES (?, ?, ?, ?, ?, ?)",
        (EVIDENCE_ID, path, name, conn.execute("SELECT COUNT(*) FROM file_list").fetchone()[0] + 1,
         deleted, partition_index),
    )


def _add_root(conn, root: str, partition_index: int = 1, files=("Default/History", "Default/Cookies")) -> None:
    for rel in files:
        _add(conn, f"{root}/{rel}", partition_index)


# Files of every Chromium artifact below a root, default and flat layout
ARTIFACT_FILES = [
    "Default/History",
    "Profile 2/History",
    "Default/Cookies",
    "Default/Network/Cookies",
    "Default/Sessions/Session_13300000000000000",
    "Default/Current Session",
    "Default/Preferences",
    "Default/Secure Preferences",
    "Local State",
    "Default/Web Data",
    "Default/Login Data",
    "Default/Favicons",
    "Default/Top Sites",
    "Default/Bookmarks",
    "Default/Media History",
    "Default/Network/TransportSecurity",
    "Default/Local Storage/leveldb/CURRENT",
    "Default/Session Storage/MANIFEST-000001",
    "Default/IndexedDB/https_example.com_0.indexeddb.leveldb/000003.log",
    "Default/Extensions/abcdefghijklmnopabcdefghijklmnop/1.0/manifest.json",
    "Default/Cache/Cache_Data/index",
    "Default/Cache/Cache_Data/f_000001",
    "Default/Sync Data/LevelDB/CURRENT",
    "History",
    "Cookies",
    "Preferences",
    "Cache/index",
]


def _build_file_list(conn) -> None:
    """Roots and files with the cases the matching must get right."""
    plain = "/ProgramData/App/User Data"
    for rel in ARTIFACT_FILES:
        _add(conn, f"{plain}/{rel}", 1)
    # The same path on a second partition: a root of its own
    _add_root(conn, plain, 2)
    _add(conn, f"{plain}/Default/Bookmarks", 2)
    # A file of the root on a partition where the root is not
    _add(conn, f"{plain}/Default/Web Data", 3)
    # ... and on a partition with other roots, so that the query reads it
    # (files that are no root signals, so the root stays on partition 1)
    _add(conn, "/Data/MixedCase/User Data/Default/Bookmarks", 2)
    _add(conn, "/Data/MixedCase/User Data/Default/Favicons", 2)
    # Deleted rows are not returned
    _add(conn, f"{plain}/Default/Top Sites", 1, deleted=1)

    # Case: LIKE ignores the case of ASCII letters, not of others
    _add_root(conn, "/Data/MixedCase/User Data")
    _add(conn, "/data/MIXEDCASE/user data/default/history", 1)
    _add(conn, "/DATA/mixedcase/User Data/DEFAULT/Local Storage/leveldb/000003.log", 1)
    _add_root(conn, "/Data/Äpp/User Data")
    _add(conn, "/Data/äpp/User Data/Default/Preferences", 1)

    # LIKE wildcards in a root path are text
    _add_root(conn, "/Data/50%_off/User Data")
    _add(conn, "/Data/50%_off/User Data/Default/Preferences", 1)
    _add(conn, "/Data/50xxoff/User Data/Default/Preferences", 1)
    _add(conn, "/Data/50%Xoff/User Data/Default/Preferences", 1)

    # A root without a leading "/": the old query put "%" in front of it,
    # so it may follow any text
    _add_root(conn, "ProgramData/Relative/User Data")
    _add(conn, "ProgramData/Relative/User Data/Default/Preferences", 1)
    _add(conn, "/Copy/ProgramData/Relative/User Data/Default/Preferences", 1)
    _add(conn, "/CopyProgramData/Relative/User Data/Default/Bookmarks", 1)

    # Nested roots: a file below both is returned once
    _add_root(conn, "/Data/Outer/User Data")
    _add_root(conn, "/Data/Outer/User Data/Default/Inner", files=("History", "Cookies"))
    _add(conn, "/Data/Outer/User Data/Default/Inner/Default/History", 1)
    _add(conn, "/Data/Outer/User Data/Default/Inner/Preferences", 1)

    # Flat layout (CEF): the files directly below the root
    _add_root(conn, "/Data/Flat/cache", files=("Cookies", "Visited Links", "index", "data_0"))
    _add(conn, "/Data/Flat/cache/Local Storage/leveldb/CURRENT", 1)

    # Backslashes, double slashes and a trailing slash in a file list path
    _add(conn, "/ProgramData/App/User Data//Default/History", 1)
    _add(conn, "/ProgramData/App/User Data/Default/History/", 1)
    _add(conn, "\\ProgramData\\App\\User Data\\Default\\History", 1)

    # Not below a root
    _add(conn, "/ProgramData/Other/User Data/Default/History", 1)
    _add(conn, "/Users/a/AppData/Local/Google/Chrome/User Data/Default/History", 1)
    conn.commit()


def _per_root_search(conn, roots, *, artifact, filename_patterns=None, path_patterns=None):
    """The search of fdffbf5, before #100: one file list query per root."""
    normalized_path_patterns = path_patterns
    if path_patterns and artifact in _DIRECTORY_ARTIFACTS:
        normalized_path_patterns = [
            p if p.endswith('%') else p.rstrip('/') + '/%' for p in path_patterns
        ]
    merged = discover_from_file_list(
        conn, EVIDENCE_ID,
        filename_patterns=filename_patterns,
        path_patterns=normalized_path_patterns,
        exclude_deleted=True,
    )
    for root in roots:
        partition_filter = {root.partition_index} if root.partition_index is not None else None
        patterns = []
        for flat_profile in (False, True):
            # The root as it is, as the search of that time took it. Not
            # get_patterns_for_root: its patterns are for iter_paths and hold
            # the root escaped for it, which a file list query does not read.
            root_path = normalize_root_path(root.root_path)
            if not root_path:
                continue
            for relative in get_root_relative_patterns(artifact, flat_profile=flat_profile):
                sql_pattern = glob_to_sql_like(f"{root_path}/{relative}")
                if artifact in _DIRECTORY_ARTIFACTS and not sql_pattern.endswith('%'):
                    sql_pattern = sql_pattern.rstrip('/') + '/%'
                patterns.append(sql_pattern)
        patterns = _dedupe_patterns(patterns)
        if not patterns:
            continue
        result = discover_from_file_list(
            conn, EVIDENCE_ID,
            filename_patterns=filename_patterns,
            path_patterns=patterns,
            partition_filter=partition_filter,
            exclude_deleted=True,
        )
        merged = _merge_discovery_results(merged, result)
    return merged


def _found(result: FileListDiscoveryResult):
    """The matches with partition, in their order."""
    return [
        (partition, [(m.file_path, m.partition_index, m.inode) for m in matches])
        for partition, matches in result.matches_by_partition.items()
    ]


# --- Same files as one query per root -------------------------------------------

@pytest.mark.parametrize("artifact", sorted(CHROMIUM_ARTIFACTS))
def test_same_files_as_one_query_per_root(evidence_db, artifact):
    _build_file_list(evidence_db)
    roots = discover_embedded_roots(evidence_db, EVIDENCE_ID)
    assert len(roots) >= 9, roots

    result, found_roots = discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact=artifact,
    )
    expected = _per_root_search(evidence_db, roots, artifact=artifact)

    assert found_roots == roots
    assert _found(result) == _found(expected)
    assert result.total_matches == expected.total_matches
    assert result.partitions_with_matches == expected.partitions_with_matches
    assert result.notes == expected.notes == []


@pytest.mark.parametrize(
    "artifact, filename_patterns, path_patterns",
    [
        ("history", ["History"], ["%Google%Chrome%User Data%"]),
        ("sessions", ["Current Session", "Session_*"], None),
        ("local_storage", ["CURRENT", "*.log"], ["%Google/Chrome/User Data/%/Local Storage/leveldb"]),
        ("cache", ["index", "f_*", "data_*"], None),
        ("preferences", ["Preferences"], None),
    ],
)
def test_same_files_with_file_name_and_path_patterns(
    evidence_db, artifact, filename_patterns, path_patterns,
):
    _build_file_list(evidence_db)
    roots = discover_embedded_roots(evidence_db, EVIDENCE_ID)

    result, _ = discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact=artifact,
        filename_patterns=filename_patterns, path_patterns=path_patterns,
    )
    expected = _per_root_search(
        evidence_db, roots, artifact=artifact,
        filename_patterns=filename_patterns, path_patterns=path_patterns,
    )

    assert _found(result) == _found(expected)
    assert result.total_matches > 0


def test_root_matches_only_files_on_its_partition(evidence_db):
    root = "/ProgramData/App/User Data"
    _add_root(evidence_db, root, 2)
    _add(evidence_db, f"{root}/Default/Preferences", 2)
    _add(evidence_db, f"{root}/Default/Preferences", 3)
    evidence_db.commit()

    result, roots = discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact="preferences", filename_patterns=["Preferences"],
        path_patterns=CHROME_ONLY,
    )

    assert [(r.root_path, r.partition_index) for r in roots] == [(root, 2)]
    assert [(m.file_path, m.partition_index) for m in result.get_all_matches()] == [
        (f"{root}/Default/Preferences", 2),
    ]


def test_root_without_partition_matches_every_partition(evidence_db):
    """A root built without a partition was searched on every partition."""
    root = "/ProgramData/App/User Data"
    _add(evidence_db, f"{root}/Default/Preferences", 2)
    _add(evidence_db, f"{root}/Default/Preferences", 3)
    evidence_db.commit()
    roots = [EmbeddedRoot(root_path=root, partition_index=None, signals=[], signal_count=0)]

    result, _ = discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact="preferences", embedded_roots=roots,
    )

    assert _found(result) == _found(_per_root_search(evidence_db, roots, artifact="preferences"))
    assert result.partitions_with_matches == [2, 3]


def test_star_in_a_root_path_is_text(evidence_db):
    """A '*' or '?' in a root path from the evidence is not a wildcard (#100)."""
    root = "/Data/App*?/User Data"
    _add_root(evidence_db, root)
    _add(evidence_db, f"{root}/Default/Preferences")
    # Would match if '*' and '?' were wildcards; not roots themselves
    _add(evidence_db, "/Data/AppXYZ/User Data/Default/Preferences")
    _add(evidence_db, "/Data/App*X/User Data/Default/Preferences")
    evidence_db.commit()

    result, roots = discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact="preferences", filename_patterns=["Preferences"],
        path_patterns=CHROME_ONLY,
    )

    assert [r.root_path for r in roots] == [root]
    assert [m.file_path for m in result.get_all_matches()] == [f"{root}/Default/Preferences"]


def test_root_too_long_for_a_query_is_still_left_out(evidence_db):
    """Same files as before: a root too long for a query is left out with a note (#109)."""
    long_root = "/ProgramData/" + "_" * 25_000 + "/User Data"
    _add_root(evidence_db, long_root)
    _add(evidence_db, f"{long_root}/Default/Preferences")
    _add_root(evidence_db, "/ProgramData/App/User Data")
    _add(evidence_db, "/ProgramData/App/User Data/Default/Preferences")
    evidence_db.commit()
    skipped = []

    result, roots = discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact="preferences", skipped_roots=skipped,
    )

    assert [r.root_path for r in skipped] == [long_root]
    assert len(result.notes) == 1 and "too long" in result.notes[0]
    assert [m.file_path for m in result.get_all_matches()] == [
        "/ProgramData/App/User Data/Default/Preferences",
    ]


# --- The regex behaves like SQLite LIKE -------------------------------------------

def _sqlite_like(conn, text: str, pattern: str) -> bool:
    return bool(conn.execute("SELECT ? LIKE ? ESCAPE '\\'", (text, pattern)).fetchone()[0])


def _regex_like(text: str, pattern: str) -> bool:
    regex = re.compile(_like_regex_source(pattern), re.DOTALL | re.IGNORECASE | re.ASCII)
    return regex.fullmatch(text) is not None


@pytest.mark.parametrize(
    "text, pattern",
    [
        ("Default/History", "default/history"),
        ("Ä", "ä"),             # not ASCII: case counts
        ("K", "k"),        # Kelvin sign is not "k"
        ("ſ", "s"),             # long s is not "s"
        ("a\nb", "a_b"),        # "_" and "%" match a line break
        ("a\nb", "a%"),
        ("a%b", "a\\%b"),
        ("axb", "a\\%b"),
        ("a_b", "a\\_b"),
        ("a\\", "a\\"),         # an escape at the end matches nothing
        ("ab", "a\\b"),         # an escaped ordinary character is itself
        ("a.b", "a.b"),
        ("axb", "a.b"),
        ("a(b", "a(b"),
        ("", "%"),
        ("", "_"),
    ],
)
def test_regex_matches_like_sqlite(text, pattern):
    conn = sqlite3.connect(":memory:")
    assert _regex_like(text, pattern) == _sqlite_like(conn, text, pattern)


def test_regex_matches_like_sqlite_for_random_patterns():
    conn = sqlite3.connect(":memory:")
    rng = random.Random(100)
    alphabet = "aAbB/._%\\\nÄäKkK* "
    for _ in range(5000):
        pattern = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 7)))
        text = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 7)))
        assert _regex_like(text, pattern) == _sqlite_like(conn, text, pattern), (text, pattern)


# --- Number of queries --------------------------------------------------------------

def _queries_for_roots(evidence_db, count: int) -> tuple[int, int]:
    for index in range(count):
        root = f"/ProgramData/App{index}/User Data"
        _add_root(evidence_db, root)
        _add(evidence_db, f"{root}/Default/Sessions/Session_1")
    evidence_db.commit()
    conn = QueryRecorder(evidence_db)
    result, roots = discover_artifacts_with_embedded_roots(
        conn, EVIDENCE_ID, artifact="sessions",
        filename_patterns=["Current Session", "Session_*"],
        path_patterns=["%Google/Chrome/User Data/%/Sessions/%"],
    )
    assert len(roots) == count
    assert result.total_matches == count
    return len(conn.queries), len(roots)


@pytest.mark.parametrize("count", [1, 20, 300])
def test_number_of_queries_does_not_grow_with_the_roots(evidence_db, count):
    """Artifact query, root query and one query for all roots (#100)."""
    queries, _ = _queries_for_roots(evidence_db, count)
    assert queries == 3


def test_no_root_query_with_the_roots_given(evidence_db):
    """An extractor that searches several artifacts discovers the roots once (#100)."""
    _add_root(evidence_db, "/ProgramData/App/User Data")
    evidence_db.commit()
    roots = discover_embedded_roots(evidence_db, EVIDENCE_ID)
    conn = QueryRecorder(evidence_db)
    callbacks = Mock()

    _, returned = discover_artifacts_with_embedded_roots(
        conn, EVIDENCE_ID, artifact="history", filename_patterns=["History"],
        embedded_roots=roots, callbacks=callbacks,
    )

    assert returned == roots
    # Artifact query and the query for the roots, no root query
    assert len(conn.queries) == 2
    assert not any("%/Visited Links" in query for query in conn.queries)
    callbacks.on_log.assert_not_called()


def test_no_query_for_roots_without_roots(evidence_db):
    _add(evidence_db, "/Users/a/AppData/Local/Google/Chrome/User Data/Default/History")
    evidence_db.commit()
    conn = QueryRecorder(evidence_db)

    result, roots = discover_artifacts_with_embedded_roots(
        conn, EVIDENCE_ID, artifact="history", filename_patterns=["History"],
        path_patterns=["%Google/Chrome/User Data/%"],
    )

    assert roots == []
    assert result.total_matches == 1
    assert len(conn.queries) == 2


# --- Number of roots in the evidence log ------------------------------------------

def _log_calls(callbacks: Mock):
    return [(call.args[0], call.args[1]) for call in callbacks.on_log.call_args_list]


def test_number_of_roots_is_logged(evidence_db):
    for index in range(3):
        _add_root(evidence_db, f"/ProgramData/App{index}/User Data")
    evidence_db.commit()
    callbacks = Mock()

    roots = discover_embedded_roots(evidence_db, EVIDENCE_ID, callbacks=callbacks)

    assert len(roots) == 3
    assert _log_calls(callbacks) == [("Found 3 embedded Chromium root(s) in the file list", "info")]


def test_no_log_line_without_roots(evidence_db):
    _add(evidence_db, "/Data/readme.txt")
    evidence_db.commit()
    callbacks = Mock()

    assert discover_embedded_roots(evidence_db, EVIDENCE_ID, callbacks=callbacks) == []
    callbacks.on_log.assert_not_called()


def test_many_roots_give_a_warning(evidence_db, monkeypatch):
    monkeypatch.setattr(embedded, "EMBEDDED_ROOT_WARNING_LIMIT", 2)
    for index in range(3):
        _add_root(evidence_db, f"/ProgramData/App{index}/User Data")
    evidence_db.commit()
    callbacks = Mock()

    discover_embedded_roots(evidence_db, EVIDENCE_ID, callbacks=callbacks)

    calls = _log_calls(callbacks)
    assert len(calls) == 1
    message, level = calls[0]
    assert level == "warning"
    assert message.startswith("3 embedded Chromium roots found in the file list (more than 2)")


def test_limit_itself_gives_no_warning(evidence_db, monkeypatch):
    monkeypatch.setattr(embedded, "EMBEDDED_ROOT_WARNING_LIMIT", 3)
    for index in range(3):
        _add_root(evidence_db, f"/ProgramData/App{index}/User Data")
    evidence_db.commit()
    callbacks = Mock()

    discover_embedded_roots(evidence_db, EVIDENCE_ID, callbacks=callbacks)

    assert [level for _, level in _log_calls(callbacks)] == ["info"]


def test_discovery_logs_the_roots_it_discovers(evidence_db):
    _add_root(evidence_db, "/ProgramData/App/User Data")
    evidence_db.commit()
    callbacks = Mock()

    discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact="history", filename_patterns=["History"], callbacks=callbacks,
    )

    assert _log_calls(callbacks) == [("Found 1 embedded Chromium root(s) in the file list", "info")]


def test_root_without_partition_and_rows_without_partition(evidence_db):
    """Rows without a partition (read as 0) reach a root on partition 0 only
    as with one query per root: the root without a partition gets a query of
    its own (#100)."""
    _add(evidence_db, "/A/User Data/Default/Preferences", None)
    _add(evidence_db, "/A/User Data/Default/Preferences", 0)
    _add(evidence_db, "/B/User Data/Default/Preferences", None)
    _add(evidence_db, "/B/User Data/Default/Preferences", 2)
    evidence_db.commit()
    roots = [
        EmbeddedRoot(root_path="/A/User Data", partition_index=0, signals=[], signal_count=0),
        EmbeddedRoot(root_path="/B/User Data", partition_index=None, signals=[], signal_count=0),
    ]

    result, _ = discover_artifacts_with_embedded_roots(
        evidence_db, EVIDENCE_ID, artifact="preferences", embedded_roots=roots,
    )

    assert _found(result) == _found(_per_root_search(evidence_db, roots, artifact="preferences"))
    # /A only from its row on partition 0, /B from every partition
    assert sorted(m.inode for m in result.get_all_matches()) == [2, 3, 4]


class _CountingDict(dict):
    def __init__(self, *args):
        super().__init__(*args)
        self.lookups = 0

    def get(self, *args):
        self.lookups += 1
        return super().get(*args)


def test_folders_are_looked_up_only_at_the_length_of_a_root():
    """A deep path costs no lookup for folders no root is as long as (#100)."""
    root = "/ProgramData/App/User Data"
    index = embedded._RootIndex(
        [(EmbeddedRoot(root_path=root, partition_index=1, signals=[], signal_count=0), root)]
    )
    index._absolute[1] = _CountingDict(index._absolute[1])
    suffix_regex = embedded._compile_suffix_regex(embedded._root_suffix_patterns("history"))

    # A "/" every 3 characters, none at the length of the root (26)
    deep = "/" + "/".join(["dd"] * 2000) + "/Default/History"
    assert deep[len(root)] != "/"
    assert index.find(FileListMatch(file_path=deep, file_name="History", partition_index=1), suffix_regex) == []
    assert index._absolute[1].lookups == 0

    below = f"{root}/Default/History"
    assert index.find(FileListMatch(file_path=below, file_name="History", partition_index=1), suffix_regex) == [0]
    assert index._absolute[1].lookups == 1


# ---------------------------------------------------------------------------
# Root paths per partition for the browser detection (#130)
# ---------------------------------------------------------------------------

class TestEmbeddedRootPathIndex:
    """EmbeddedRootPathIndex gives the roots of get_embedded_root_paths, normalised once."""

    ROOTS = [
        EmbeddedRoot("/ProgramData/A/User Data", 1, ["cookies", "history"], 2),
        EmbeddedRoot("/ProgramData/B/User Data", 2, ["cookies", "history"], 2),
        EmbeddedRoot("/ProgramData/C/User Data", 1, ["cookies", "history"], 2),
        EmbeddedRoot("/ProgramData/D/User Data", None, ["cookies", "history"], 2),
        EmbeddedRoot("/ProgramData/E/User Data", 0, ["cookies", "history"], 2),
        EmbeddedRoot("", 2, ["cookies", "history"], 2),
    ]

    @pytest.mark.parametrize("partition_index", [None, 0, 1, 2, 3, -1])
    def test_same_roots_as_get_embedded_root_paths(self, partition_index):
        index = EmbeddedRootPathIndex(self.ROOTS)
        expected = EmbeddedRootPaths(get_embedded_root_paths(self.ROOTS, partition_index))

        paths = index.for_partition(partition_index)

        assert isinstance(paths, EmbeddedRootPaths)
        assert paths._roots == expected._roots

    def test_partitions(self):
        index = EmbeddedRootPathIndex(self.ROOTS)
        # None: every root, also the one without a partition
        assert len(index.for_partition(None)) == 5
        assert index.for_partition(1)._roots == {"programdata/a/user data", "programdata/c/user data"}
        assert index.for_partition(0)._roots == {"programdata/e/user data"}
        # A root without a partition is not a root of a numbered partition
        assert all("programdata/d/user data" not in index.for_partition(p)._roots for p in (0, 1, 2))
        assert not index.for_partition(7)

    @pytest.mark.parametrize("roots", [None, []])
    def test_without_roots(self, roots):
        index = EmbeddedRootPathIndex(roots)
        assert not index.for_partition(None)
        assert not index.for_partition(1)

    def test_paths_of_a_partition_are_built_once(self):
        index = EmbeddedRootPathIndex(self.ROOTS)
        assert index.for_partition(1) is index.for_partition(1)
        assert index.for_partition(None) is index.for_partition(None)
