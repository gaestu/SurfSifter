"""
Tests for file_list_discovery module.

Tests multi-partition discovery functionality using file_list table.
"""
import json
import logging
import sqlite3
import pytest
from pathlib import Path
from unittest.mock import MagicMock, patch

from core.evidence_fs import MountedFS
from tests.fixtures.file_list_discovery import (
    EWF_PATHS,
    FileListFailure,
    PartitionFS,
    QueryRecorder,
    add_to_file_list,
    mock_callbacks,
)
from extractors._shared import file_list_discovery
from extractors._shared.file_list_discovery import (
    FILE_LIST_ERROR_TITLE,
    LISTED,
    LISTED_DELETED,
    FILE_LIST_REQUIRED_MESSAGE,
    FILE_LIST_REQUIRED_TITLE,
    MAX_PATTERNS_PER_QUERY,
    NO_EWF_PATHS_REASON,
    FileListError,
    FileListMatch,
    FileListDiscoveryResult,
    FileListMissingError,
    FileListQueryError,
    abort_extraction,
    abort_on_discovery_error,
    abort_on_file_list_error,
    discovery_error_message,
    file_list_error_message,
    file_list_error_title,
    discover_from_file_list,
    glob_to_sql_like,
    check_file_list_available,
    get_partition_stats,
    get_ewf_paths_from_evidence_fs,
    get_open_partition_index,
    is_on_open_filesystem,
    listed_file_states,
    open_listed_partition,
    open_partition_handle,
    open_partition_for_extraction,
    PartitionUnavailable,
    record_failed_copy,
    record_failed_copies,
    record_skipped_partition,
    require_file_list,
    unreadable_partition_reason,
)


# ============================================================================
# Test Fixtures
# ============================================================================

@pytest.fixture
def evidence_db(tmp_path):
    """Create an in-memory evidence database with file_list table."""
    db_path = tmp_path / "test_evidence.sqlite"
    conn = sqlite3.connect(str(db_path))

    # Create file_list table matching real schema
    conn.execute("""
        CREATE TABLE file_list (
            id INTEGER PRIMARY KEY,
            evidence_id INTEGER NOT NULL,
            file_path TEXT,
            file_name TEXT,
            extension TEXT,
            size_bytes INTEGER,
            created_ts TEXT,
            modified_ts TEXT,
            accessed_ts TEXT,
            inode INTEGER,
            deleted INTEGER DEFAULT 0,
            metadata TEXT,
            partition_index INTEGER,
            import_source TEXT
        )
    """)

    conn.commit()
    yield conn
    conn.close()


@pytest.fixture
def populated_db(evidence_db):
    """Populate file_list with multi-partition test data."""
    evidence_id = 1

    # Partition 3: Main Windows partition with browser data
    test_files = [
        # Chrome on partition 3
        (evidence_id, "Users/John/AppData/Local/Google/Chrome/User Data/Default/History",
         "History", None, 1024000, 12345, 0, 3),
        (evidence_id, "Users/John/AppData/Local/Google/Chrome/User Data/Default/Cookies",
         "Cookies", None, 512000, 12346, 0, 3),
        (evidence_id, "Users/John/AppData/Local/Google/Chrome/User Data/Profile 1/History",
         "History", None, 800000, 12347, 0, 3),

        # Firefox on partition 3
        (evidence_id, "Users/John/AppData/Roaming/Mozilla/Firefox/Profiles/abc123.default/places.sqlite",
         "places.sqlite", ".sqlite", 2048000, 12350, 0, 3),
        (evidence_id, "Users/John/AppData/Roaming/Mozilla/Firefox/Profiles/abc123.default/cookies.sqlite",
         "cookies.sqlite", ".sqlite", 256000, 12351, 0, 3),

        # Edge on partition 3
        (evidence_id, "Users/John/AppData/Local/Microsoft/Edge/User Data/Default/History",
         "History", None, 900000, 12360, 0, 3),

        # Partition 4: Secondary partition with old Chrome installation
        (evidence_id, "Users/OldUser/AppData/Local/Google/Chrome/User Data/Default/History",
         "History", None, 600000, 22345, 0, 4),
        (evidence_id, "Users/OldUser/AppData/Local/Google/Chrome/User Data/Default/Cookies",
         "Cookies", None, 300000, 22346, 0, 4),

        # Partition 5: Portable Firefox
        (evidence_id, "PortableApps/FirefoxPortable/Data/profile/places.sqlite",
         "places.sqlite", ".sqlite", 1500000, 32350, 0, 5),

        # Deleted file on partition 3 (should be excluded by default)
        (evidence_id, "Users/John/AppData/Local/Google/Chrome/User Data/Default/History-journal",
         "History-journal", None, 50000, 12348, 1, 3),

        # Unrelated files
        (evidence_id, "Windows/System32/config/SYSTEM",
         "SYSTEM", None, 10000000, 99999, 0, 3),
        (evidence_id, "Users/John/Documents/report.docx",
         "report.docx", ".docx", 50000, 88888, 0, 3),
    ]

    evidence_db.executemany("""
        INSERT INTO file_list
        (evidence_id, file_path, file_name, extension, size_bytes, inode, deleted, partition_index)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, test_files)
    evidence_db.commit()

    return evidence_db


@pytest.fixture
def locked_db(populated_db):
    """A second connection to the populated database, locked out by a third.

    The database uses a rollback journal, where an exclusive transaction also
    blocks readers. ``timeout=0`` makes the reader fail at once.
    """
    path = populated_db.execute("PRAGMA database_list").fetchone()[2]
    blocker = sqlite3.connect(path, isolation_level=None)
    blocker.execute("BEGIN EXCLUSIVE")
    reader = sqlite3.connect(path, timeout=0)
    yield reader
    reader.close()
    blocker.execute("ROLLBACK")
    blocker.close()


@pytest.fixture
def ntfs_inode_db(evidence_db):
    """
    Populate file_list with NTFS-style inodes (MFT-ATTR-ID format).

    NTFS inodes from SleuthKit bodyfile format look like "3869-128-4"
    where: MFT_RECORD-ATTRIBUTE_TYPE-ATTRIBUTE_ID
    """
    evidence_id = 1

    # Insert with TEXT inode values (NTFS MFT format)
    evidence_db.execute("""
        INSERT INTO file_list
        (evidence_id, file_path, file_name, extension, size_bytes, inode, deleted, partition_index)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (evidence_id, "/Users/Acer/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat",
          "WebCacheV01.dat", ".dat", 15728640, "3869-128-4", 0, 3))

    evidence_db.execute("""
        INSERT INTO file_list
        (evidence_id, file_path, file_name, extension, size_bytes, inode, deleted, partition_index)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (evidence_id, "/Windows/System32/config/systemprofile/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat",
          "WebCacheV01.dat", ".dat", 26738688, "12563-128-5", 0, 3))

    evidence_db.execute("""
        INSERT INTO file_list
        (evidence_id, file_path, file_name, extension, size_bytes, inode, deleted, partition_index)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
    """, (evidence_id, "/Windows.old/Users/LIDIA-1/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat",
          "WebCacheV01.dat", ".dat", 75497472, "89697-128-4", 0, 3))

    evidence_db.commit()
    return evidence_db


# ============================================================================
# Tests: glob_to_sql_like
# ============================================================================

class TestGlobToSqlLike:
    """Tests for glob pattern to SQL LIKE conversion."""

    def test_simple_wildcard(self):
        """Single * converts to %."""
        assert glob_to_sql_like("Users/*/AppData") == "Users/%/AppData"

    def test_double_wildcard(self):
        """** converts to % (flattened)."""
        assert glob_to_sql_like("**/*.sqlite") == "%/%.sqlite"

    def test_question_mark(self):
        """? converts to _."""
        assert glob_to_sql_like("file?.db") == "file_.db"

    def test_no_wildcards(self):
        """Literal patterns pass through unchanged."""
        assert glob_to_sql_like("History") == "History"
        assert glob_to_sql_like("places.sqlite") == "places.sqlite"

    def test_escape_sql_chars(self):
        """SQL special characters are escaped."""
        assert glob_to_sql_like("file%name") == "file\\%name"
        assert glob_to_sql_like("file_name") == "file\\_name"

    def test_complex_pattern(self):
        """Complex patterns convert correctly."""
        result = glob_to_sql_like("Users/*/AppData/Local/Google/Chrome/*/History")
        assert result == "Users/%/AppData/Local/Google/Chrome/%/History"


# ============================================================================
# Tests: FileListMatch and FileListDiscoveryResult
# ============================================================================

class TestFileListMatch:
    """Tests for FileListMatch dataclass."""

    def test_to_dict(self):
        """to_dict returns expected keys."""
        match = FileListMatch(
            file_path="Users/John/History",
            file_name="History",
            partition_index=3,
            inode=12345,
            size_bytes=1024,
            extension=None,
        )

        d = match.to_dict()
        assert d["file_path"] == "Users/John/History"
        assert d["file_name"] == "History"
        assert d["partition_index"] == 3
        assert d["inode"] == 12345
        assert d["size_bytes"] == 1024
        assert d["logical_path"] == "Users/John/History"  # Alias
        assert d["path"] == "Users/John/History"  # Alias


class TestFileListMarks:
    """``extractors._shared.file_list_marks``: the one definition of the
    realloc mark, written by the File List and read by discovery (#121)."""

    def test_mark_is_a_json_object(self):
        from extractors._shared.file_list_marks import REALLOC_METADATA

        assert json.loads(REALLOC_METADATA) == {"realloc": True}

    def test_writer_and_reader_use_the_module(self):
        from extractors._shared import file_list_discovery, file_list_marks
        from extractors.system.file_list import sleuthkit_generator

        assert sleuthkit_generator.REALLOC_METADATA is file_list_marks.REALLOC_METADATA
        assert file_list_discovery._is_realloc is file_list_marks.is_realloc

    @pytest.mark.parametrize(("metadata", "expected"), [
        (json.dumps({"realloc": True}), True),
        ('{"realloc":true}', True),
        (json.dumps({"realloc": True, "other": 1}), True),
        (None, False),
        ("", False),
        (json.dumps({"realloc": False}), False),
        (json.dumps({"realloc": 1}), False),
        (json.dumps({"realloc": "true"}), False),
        (json.dumps([{"realloc": True}]), False),
        ("null", False),
        ("{not json", False),
        ("plain text of an old import", False),
        (b'{"realloc": true}', False),  # not text
        (1, False),
    ])
    def test_is_realloc(self, metadata, expected):
        from extractors._shared.file_list_marks import is_realloc

        assert is_realloc(metadata) is expected


class TestReallocMarker:
    """
    The File List writes ``{"realloc": true}`` to ``file_list.metadata`` for
    an fls row marked "(deleted-realloc)"; discovery gives it as
    ``FileListMatch.realloc`` (#121). Any other metadata is no marker.
    """

    @staticmethod
    def discover_with_metadata(conn, metadata):
        conn.execute(
            "INSERT INTO file_list (evidence_id, file_path, file_name, inode, deleted, "
            "metadata, partition_index) VALUES (1, 'cache2/entries/ABC', 'ABC', 7, 1, ?, 1)",
            (metadata,),
        )
        conn.commit()
        result = discover_from_file_list(
            conn, 1, filename_patterns=["ABC"], exclude_deleted=False,
        )
        [match] = result.get_all_matches()
        return match

    def test_realloc_marker(self, evidence_db):
        match = self.discover_with_metadata(evidence_db, json.dumps({"realloc": True}))

        assert match.realloc is True
        assert match.deleted is True
        assert match.to_dict()["realloc"] is True

    def test_marker_with_other_keys(self, evidence_db):
        match = self.discover_with_metadata(
            evidence_db, json.dumps({"realloc": True, "other": 1})
        )

        assert match.realloc is True

    @pytest.mark.parametrize("metadata", [
        None,
        "",
        json.dumps({"realloc": False}),
        json.dumps({"realloc": 1}),
        json.dumps({"realloc": "true"}),
        json.dumps({}),
        json.dumps([{"realloc": True}]),
        json.dumps(True),
        "{not json",
        "realloc",
        "imported from an old CSV file list",
    ])
    def test_anything_else_is_no_marker(self, evidence_db, metadata):
        match = self.discover_with_metadata(evidence_db, metadata)

        assert match.realloc is False
        assert "realloc" not in match.to_dict()

    def test_to_dict_has_realloc_only_when_set(self):
        common = dict(
            file_path="a/ABC", file_name="ABC", partition_index=1,
            inode=7, size_bytes=10, extension=None, deleted=True,
        )

        assert FileListMatch(**common, realloc=True).to_dict()["realloc"] is True
        assert "realloc" not in FileListMatch(**common).to_dict()
        assert "realloc" not in FileListMatch(**common, realloc=False).to_dict()


class TestFileListDiscoveryResult:
    """Tests for FileListDiscoveryResult dataclass."""

    def test_is_empty(self):
        """is_empty returns True when no matches."""
        result = FileListDiscoveryResult()
        assert result.is_empty is True
        assert result.is_multi_partition is False

    def test_is_multi_partition(self):
        """is_multi_partition detects multiple partitions."""
        result = FileListDiscoveryResult(
            matches_by_partition={3: [], 4: []},
            partitions_with_matches=[3, 4],
            total_matches=5,
        )
        assert result.is_multi_partition is True

    def test_single_partition(self):
        """Single partition not flagged as multi."""
        result = FileListDiscoveryResult(
            matches_by_partition={3: []},
            partitions_with_matches=[3],
            total_matches=5,
        )
        assert result.is_multi_partition is False

    def test_get_all_matches(self):
        """get_all_matches flattens partition groups."""
        match1 = FileListMatch("path1", "file1", 3)
        match2 = FileListMatch("path2", "file2", 3)
        match3 = FileListMatch("path3", "file3", 4)

        result = FileListDiscoveryResult(
            matches_by_partition={3: [match1, match2], 4: [match3]},
            total_matches=3,
            partitions_with_matches=[3, 4],
        )

        all_matches = result.get_all_matches()
        assert len(all_matches) == 3
        assert match1 in all_matches
        assert match3 in all_matches

    def test_get_partition_summary(self):
        """get_partition_summary returns readable string."""
        match1 = FileListMatch("path1", "file1", 3)
        match2 = FileListMatch("path2", "file2", 4)

        result = FileListDiscoveryResult(
            matches_by_partition={3: [match1], 4: [match2]},
            total_matches=2,
            partitions_with_matches=[3, 4],
        )

        summary = result.get_partition_summary()
        assert "2 matches" in summary
        assert "partition 3" in summary
        assert "partition 4" in summary


# ============================================================================
# Tests: discover_from_file_list
# ============================================================================

class TestDiscoverFromFileList:
    """Tests for discover_from_file_list function."""

    def test_no_patterns_returns_empty(self, evidence_db):
        """Returns empty result if no patterns specified."""
        result = discover_from_file_list(evidence_db, 1)
        assert result.is_empty

    def test_discover_by_filename(self, populated_db):
        """Discover files by exact filename."""
        result = discover_from_file_list(
            populated_db, 1,
            filename_patterns=["History"],
        )

        # Should find History files on partitions 3 and 4
        assert not result.is_empty
        assert result.is_multi_partition
        assert 3 in result.partitions_with_matches
        assert 4 in result.partitions_with_matches

        # Check counts
        assert len(result.matches_by_partition[3]) == 3  # Chrome Default, Profile 1, Edge
        assert len(result.matches_by_partition[4]) == 1  # Old Chrome

    def test_discover_by_filename_and_path(self, populated_db):
        """Discover files by filename AND path pattern."""
        result = discover_from_file_list(
            populated_db, 1,
            filename_patterns=["History"],
            path_patterns=["%Chrome%"],
        )

        # Should find only Chrome History files
        assert not result.is_empty
        assert result.is_multi_partition

        # Partition 3: Chrome Default + Profile 1
        assert len(result.matches_by_partition[3]) == 2
        # Partition 4: Old Chrome
        assert len(result.matches_by_partition[4]) == 1
        # Edge should be excluded
        assert result.total_matches == 3

    def test_discover_by_extension(self, populated_db):
        """Discover files by extension."""
        result = discover_from_file_list(
            populated_db, 1,
            extension_filter=[".sqlite"],
        )

        # Should find Firefox places.sqlite and cookies.sqlite
        assert not result.is_empty
        assert result.total_matches == 3  # 2 on partition 3, 1 on partition 5
        assert 3 in result.partitions_with_matches
        assert 5 in result.partitions_with_matches

    def test_discover_excludes_deleted(self, populated_db):
        """Deleted files excluded by default."""
        result = discover_from_file_list(
            populated_db, 1,
            filename_patterns=["History-journal"],
        )

        # Deleted file should be excluded
        assert result.is_empty

    def test_discover_includes_deleted_when_requested(self, populated_db):
        """Can include deleted files."""
        result = discover_from_file_list(
            populated_db, 1,
            filename_patterns=["History-journal"],
            exclude_deleted=False,
        )

        # Now should find the deleted file
        assert not result.is_empty
        assert result.total_matches == 1

    def test_discover_with_partition_filter(self, populated_db):
        """Can filter to specific partitions."""
        result = discover_from_file_list(
            populated_db, 1,
            filename_patterns=["History"],
            partition_filter={3},
        )

        # Should only find files on partition 3
        assert not result.is_empty
        assert not result.is_multi_partition
        assert result.partitions_with_matches == [3]
        assert 4 not in result.matches_by_partition

    def test_discover_firefox_sqlite(self, populated_db):
        """Discover Firefox SQLite databases."""
        result = discover_from_file_list(
            populated_db, 1,
            filename_patterns=["places.sqlite"],
            path_patterns=["%Firefox%"],
        )

        # Should find Firefox on partition 3 and portable on partition 5
        assert result.is_multi_partition
        assert 3 in result.partitions_with_matches
        assert 5 in result.partitions_with_matches

    def test_glob_pattern_in_filename(self, populated_db):
        """Glob patterns work in filename."""
        result = discover_from_file_list(
            populated_db, 1,
            filename_patterns=["*.sqlite"],
        )

        # Should find all .sqlite files
        assert result.total_matches == 3

    def test_nonexistent_evidence_id(self, populated_db):
        """Returns empty for wrong evidence_id."""
        result = discover_from_file_list(
            populated_db, 999,
            filename_patterns=["History"],
        )

        assert result.is_empty

    def test_failed_query_raises(self, caplog):
        """A failed query is not an empty result: it raises, and it is logged (#97)."""
        conn = sqlite3.connect(":memory:")  # no file_list table
        try:
            with caplog.at_level(logging.ERROR), pytest.raises(FileListQueryError) as raised:
                discover_from_file_list(conn, 1, filename_patterns=["History"])
        finally:
            conn.close()

        assert str(raised.value) == "no such table: file_list"
        assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
        assert "file_list query failed: no such table: file_list" in caplog.text

    def test_query_on_a_locked_database_raises(self, locked_db):
        with pytest.raises(FileListQueryError, match="database is locked"):
            discover_from_file_list(locked_db, 1, filename_patterns=["History"])

    def test_ntfs_mft_inode_format(self, ntfs_inode_db):
        """
        Parse NTFS MFT inode format (e.g., '3869-128-4').

        SleuthKit bodyfile format encodes NTFS inodes as MFT_RECORD-ATTR_TYPE-ATTR_ID.
        The discovery should extract the MFT record number from this format.
        """
        result = discover_from_file_list(
            ntfs_inode_db, 1,
            filename_patterns=["WebCacheV01.dat"],
            path_patterns=["%WebCache%"],
        )

        # Should find all 3 WebCache files
        assert result.total_matches == 3
        assert result.partitions_with_matches == [3]

        matches = result.matches_by_partition[3]

        # Verify inodes are extracted correctly (MFT record number only)
        inodes = {m.inode for m in matches}
        assert 3869 in inodes   # From "3869-128-4"
        assert 12563 in inodes  # From "12563-128-5"
        assert 89697 in inodes  # From "89697-128-4"

        # Verify all paths are found including Windows.old
        paths = {m.file_path for m in matches}
        assert "/Users/Acer/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat" in paths
        assert "/Windows/System32/config/systemprofile/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat" in paths
        assert "/Windows.old/Users/LIDIA-1/AppData/Local/Microsoft/Windows/WebCache/WebCacheV01.dat" in paths


# ============================================================================
# Tests: many patterns (several queries)
# ============================================================================

def _add_files(conn, rows):
    """rows: (file_path, partition_index); row ids follow the order given."""
    conn.executemany(
        "INSERT INTO file_list (evidence_id, file_path, file_name, deleted, partition_index) "
        "VALUES (1, ?, ?, 0, ?)",
        [(path, path.rsplit("/", 1)[-1], partition) for path, partition in rows],
    )
    conn.commit()


def _filler_patterns(count):
    return [f"%/no-such-folder-{i:04d}/%" for i in range(count)]


class TestManyPatterns:
    """SQLite rejects a query with 1000 OR-ed patterns; the helper splits the list."""

    def test_match_for_a_pattern_in_a_later_query(self, evidence_db):
        _add_files(evidence_db, [("/Users/a/Chrome/Default/History", 2)])
        patterns = _filler_patterns(1200) + ["%/Chrome/Default/%"]

        result = discover_from_file_list(evidence_db, 1, filename_patterns=["History"], path_patterns=patterns)

        assert result.total_matches == 1
        assert result.matches_by_partition[2][0].file_path == "/Users/a/Chrome/Default/History"

    def test_number_of_queries(self, evidence_db):
        one = QueryRecorder(evidence_db)
        discover_from_file_list(one, 1, path_patterns=_filler_patterns(MAX_PATTERNS_PER_QUERY))
        assert len(one.queries) == 1

        two = QueryRecorder(evidence_db)
        discover_from_file_list(two, 1, path_patterns=_filler_patterns(MAX_PATTERNS_PER_QUERY + 1))
        assert len(two.queries) == 2

    def test_row_matching_patterns_of_two_queries_is_returned_once(self, evidence_db):
        _add_files(evidence_db, [("/Users/a/Chrome/User Data/Default/History", 1)])
        patterns = ["%/Chrome/%"] + _filler_patterns(MAX_PATTERNS_PER_QUERY) + ["%/User Data/%"]

        result = discover_from_file_list(evidence_db, 1, path_patterns=patterns)

        assert result.total_matches == 1
        assert len(result.matches_by_partition[1]) == 1

    def test_result_of_several_queries_is_ordered_by_rowid(self, evidence_db):
        # The first row matches a pattern of the second query, and the other way round.
        _add_files(evidence_db, [
            ("/b/late-pattern/one", 1),
            ("/a/early-pattern/two", 1),
            ("/c/late-pattern/three", 1),
        ])
        patterns = ["%/early-pattern/%"] + _filler_patterns(MAX_PATTERNS_PER_QUERY) + ["%/late-pattern/%"]

        result = discover_from_file_list(evidence_db, 1, path_patterns=patterns)

        assert [m.file_name for m in result.matches_by_partition[1]] == ["one", "two", "three"]
        # Independent of how the patterns are spread over the queries
        reversed_result = discover_from_file_list(evidence_db, 1, path_patterns=list(reversed(patterns)))
        assert [m.file_name for m in reversed_result.matches_by_partition[1]] == ["one", "two", "three"]

    def test_many_filename_patterns(self, evidence_db):
        _add_files(evidence_db, [("/Users/a/Chrome/Default/History", 1), ("/Users/a/Chrome/Default/Cookies", 1)])
        names = [f"no-such-file-{i:04d}" for i in range(900)] + ["History"]

        result = discover_from_file_list(
            evidence_db, 1, filename_patterns=names, path_patterns=["%/Chrome/%"]
        )

        assert [m.file_name for m in result.get_all_matches()] == ["History"]

    def test_failed_query_gives_no_partial_result(self, evidence_db):
        """The first query has a match; the failure of the second is not hidden by it."""
        _add_files(evidence_db, [("/a/early-pattern/two", 1)])
        patterns = ["%/early-pattern/%"] + _filler_patterns(MAX_PATTERNS_PER_QUERY)
        conn = QueryRecorder(evidence_db, fail_on_query=2)

        with pytest.raises(FileListQueryError, match="database is locked"):
            discover_from_file_list(conn, 1, path_patterns=patterns)

        assert len(conn.queries) == 2

    def test_partition_filter_applies_to_every_query(self, evidence_db):
        _add_files(evidence_db, [("/x/late-pattern/one", 1), ("/x/late-pattern/two", 2)])
        patterns = _filler_patterns(MAX_PATTERNS_PER_QUERY) + ["%/late-pattern/%"]

        result = discover_from_file_list(evidence_db, 1, path_patterns=patterns, partition_filter={2})

        assert result.partitions_with_matches == [2]
        assert [m.file_name for m in result.get_all_matches()] == ["two"]


# ============================================================================
# Tests: Utility Functions
# ============================================================================

class TestCheckFileListAvailable:
    """Tests for check_file_list_available function."""

    def test_empty_database(self, evidence_db):
        """Returns False for empty file_list."""
        available, count = check_file_list_available(evidence_db, 1)
        assert available is False
        assert count == 0

    def test_populated_database(self, populated_db):
        """Returns True for populated file_list."""
        available, count = check_file_list_available(populated_db, 1)
        assert available is True
        assert count > 0

    def test_other_evidence_has_no_file_list(self, populated_db):
        """No rows for this evidence is "no file list", not an error."""
        assert check_file_list_available(populated_db, 999) == (False, 0)

    def test_missing_table_raises(self, caplog):
        """A database without the table is an error, not "no file list" (#97)."""
        conn = sqlite3.connect(":memory:")
        try:
            with caplog.at_level(logging.ERROR), pytest.raises(FileListQueryError) as raised:
                check_file_list_available(conn, 1)
        finally:
            conn.close()

        assert str(raised.value) == "no such table: file_list"
        assert isinstance(raised.value.__cause__, sqlite3.OperationalError)
        assert "file_list availability check failed: no such table: file_list" in caplog.text

    def test_locked_database_raises(self, locked_db, caplog):
        """The file list has a row, but another connection holds the database (#97)."""
        with caplog.at_level(logging.ERROR), pytest.raises(FileListQueryError) as raised:
            check_file_list_available(locked_db, 1)

        assert str(raised.value) == "database is locked"
        assert "file_list availability check failed: database is locked" in caplog.text

    def test_available_again_after_the_lock_is_released(self, populated_db):
        """The error is the lock, not the data: the same check succeeds afterwards."""
        path = populated_db.execute("PRAGMA database_list").fetchone()[2]
        blocker = sqlite3.connect(path, isolation_level=None)
        reader = sqlite3.connect(path, timeout=0)
        try:
            blocker.execute("BEGIN EXCLUSIVE")
            with pytest.raises(FileListQueryError):
                check_file_list_available(reader, 1)
            blocker.execute("ROLLBACK")

            available, count = check_file_list_available(reader, 1)
        finally:
            reader.close()
            blocker.close()

        assert available is True
        assert count > 0


class TestRequireFileList:
    """Tests for require_file_list: the file list is the only source (#91)."""

    def test_returns_the_number_of_rows(self, populated_db):
        _, count = check_file_list_available(populated_db, 1)

        assert require_file_list(populated_db, 1) == count
        assert count > 0

    def test_empty_file_list_raises(self, evidence_db):
        with pytest.raises(FileListMissingError) as raised:
            require_file_list(evidence_db, 1)

        assert str(raised.value) == FILE_LIST_REQUIRED_MESSAGE

    def test_other_evidence_has_no_file_list(self, populated_db):
        """Rows of another evidence in the same database do not count."""
        with pytest.raises(FileListMissingError):
            require_file_list(populated_db, 999)

    def test_no_connection_raises(self):
        """A run without a database connection has no file list to search."""
        with pytest.raises(FileListMissingError) as raised:
            require_file_list(None, 1)

        assert str(raised.value) == FILE_LIST_REQUIRED_MESSAGE

    def test_database_error_is_not_a_missing_file_list(self, locked_db):
        """Whether there is a file list is unknown: the query error is kept (#97)."""
        with pytest.raises(FileListQueryError) as raised:
            require_file_list(locked_db, 1)

        assert not isinstance(raised.value, FileListMissingError)
        assert str(raised.value) == "database is locked"

    def test_both_errors_are_caught_as_file_list_error(self, evidence_db, locked_db):
        """Extractors catch the base class and end the run through one helper."""
        with pytest.raises(FileListError):
            require_file_list(evidence_db, 1)
        with pytest.raises(FileListError):
            require_file_list(locked_db, 1)

    def test_message_asks_for_the_file_list_extractor(self):
        assert FILE_LIST_REQUIRED_TITLE == "File list required"
        assert FILE_LIST_REQUIRED_MESSAGE == (
            "No file list for this evidence. The extractor finds files through the "
            "file list and does not search the filesystem. Run the File List extractor first."
        )


class TestOpenPartitionForExtractionWithoutIndex:
    """Without a partition index the first argument is the filesystem itself (#91)."""

    def test_filesystem_is_yielded(self, tmp_path):
        fs = MountedFS(tmp_path)

        with open_partition_for_extraction(fs, None) as opened:
            assert opened is fs

    @pytest.mark.parametrize(
        "paths",
        [EWF_PATHS, tuple(EWF_PATHS), EWF_PATHS[0], str(EWF_PATHS[0]), []],
        ids=["list", "tuple", "path", "str", "empty-list"],
    )
    def test_ewf_paths_are_rejected(self, paths):
        """EWF paths were yielded as the "filesystem", and nothing was read from them."""
        with pytest.raises(TypeError, match="needs the evidence filesystem"):
            with open_partition_for_extraction(paths, None):
                pytest.fail("EWF paths were yielded as a filesystem")

    def test_ewf_paths_with_an_index_open_the_partition(self, tmp_path, monkeypatch):
        """Unchanged: with an index the paths are opened."""
        opened = []

        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            fs = PartitionFS(tmp_path, partition_index, ewf_paths)
            opened.append(fs)
            return fs

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)

        with open_partition_for_extraction(EWF_PATHS, 2) as fs:
            assert fs is opened[0]
            assert fs.partition_index == 2

        assert opened[0].closed is True

    @pytest.mark.parametrize("partition_index", [0, -1, 2])
    def test_filesystem_with_an_index_is_rejected(self, tmp_path, monkeypatch, partition_index):
        """A filesystem with a partition index failed with "'MountedFS' object is not
        subscriptable" (#101); it is now rejected before anything is opened."""
        opened = []
        monkeypatch.setattr(
            "core.evidence_fs.open_ewf_partition",
            lambda *args, **kwargs: opened.append(args),
        )

        with pytest.raises(TypeError, match="needs the EWF paths when a partition index is given"):
            with open_partition_for_extraction(MountedFS(tmp_path), partition_index):
                pytest.fail("a filesystem was opened as EWF paths")

        assert opened == []


class TestGetPartitionStats:
    """Tests for get_partition_stats function."""

    def test_partition_stats(self, populated_db):
        """Returns correct per-partition counts."""
        stats = get_partition_stats(populated_db, 1)

        assert 3 in stats
        assert 4 in stats
        assert 5 in stats

        # Partition 3 has most files
        assert stats[3] > stats[4]
        assert stats[3] > stats[5]


class TestGetEwfPathsFromEvidenceFs:
    """Tests for get_ewf_paths_from_evidence_fs function."""

    def test_with_ewf_paths_attribute(self):
        """Extracts from ewf_paths attribute."""
        mock_fs = MagicMock()
        mock_fs.ewf_paths = [Path("/evidence/image.E01")]

        result = get_ewf_paths_from_evidence_fs(mock_fs)
        assert result == [Path("/evidence/image.E01")]

    def test_with_source_path_attribute(self):
        """Falls back to source_path attribute."""
        mock_fs = MagicMock()
        mock_fs.ewf_paths = None
        mock_fs.source_path = Path("/evidence/disk.E01")

        result = get_ewf_paths_from_evidence_fs(mock_fs)
        assert result == [Path("/evidence/disk.E01")]

    def test_with_non_ewf_source(self):
        """Returns None for non-EWF sources."""
        mock_fs = MagicMock()
        mock_fs.ewf_paths = None
        mock_fs.source_path = Path("/mnt/evidence")

        result = get_ewf_paths_from_evidence_fs(mock_fs)
        assert result is None

    def test_with_no_attributes(self):
        """Returns None when no relevant attributes."""
        mock_fs = MagicMock(spec=[])

        result = get_ewf_paths_from_evidence_fs(mock_fs)
        assert result is None

    @pytest.mark.parametrize("name", ["case.E01", "case.ex01"])
    def test_directory_evidence_named_like_an_image(self, tmp_path, name):
        """A folder is never an EWF image, whatever its name (#118)."""
        folder = tmp_path / name
        folder.mkdir()

        assert get_ewf_paths_from_evidence_fs(MountedFS(folder)) is None

    def test_e01_file_source_path(self, tmp_path):
        """Control: an existing .E01 file is still an image."""
        image = tmp_path / "disk.E01"
        image.write_bytes(b"")
        mock_fs = MagicMock(spec=["source_path"], source_path=image)

        assert get_ewf_paths_from_evidence_fs(mock_fs) == [image]


# ============================================================================
# Tests: Which file list rows can be read from which filesystem (#79)
# ============================================================================

@pytest.fixture
def directory_fs(tmp_path):
    """Directory evidence: one filesystem, no partition index, no EWF paths."""
    return MountedFS(tmp_path)


@pytest.fixture
def ewf_fs(tmp_path):
    """Stand-in for partition 2 of an EWF image."""
    return PartitionFS(tmp_path, 2, EWF_PATHS)


class TestGetOpenPartitionIndex:
    """Tests for get_open_partition_index function."""

    def test_directory_evidence_is_zero(self, directory_fs):
        assert get_open_partition_index(directory_fs) == 0

    def test_filesystem_with_partition_index(self, ewf_fs):
        assert get_open_partition_index(ewf_fs) == 2

    @pytest.mark.parametrize("value", [None, "2", True, MagicMock()])
    def test_value_that_is_not_a_number_is_zero(self, value):
        fs = MagicMock()
        fs.partition_index = value

        assert get_open_partition_index(fs) == 0


class TestIsOnOpenFilesystem:
    """Tests for is_on_open_filesystem function."""

    @pytest.mark.parametrize("partition_index", [None, 0, -1])
    def test_directory_evidence_rows_without_a_number(self, directory_fs, partition_index):
        assert is_on_open_filesystem(directory_fs, partition_index) is True

    @pytest.mark.parametrize("partition_index", [1, 2, 7])
    def test_directory_evidence_numbered_rows(self, directory_fs, partition_index):
        assert is_on_open_filesystem(directory_fs, partition_index) is False

    def test_own_index_of_a_filesystem_without_ewf_paths(self, tmp_path):
        fs = PartitionFS(tmp_path, 1, None)

        assert is_on_open_filesystem(fs, 1) is True
        assert is_on_open_filesystem(fs, 0) is True
        assert is_on_open_filesystem(fs, -1) is True
        assert is_on_open_filesystem(fs, 2) is False

    def test_ewf_image_matches_only_the_open_partition(self, ewf_fs):
        assert is_on_open_filesystem(ewf_fs, 2) is True
        assert is_on_open_filesystem(ewf_fs, None) is True
        # Rows without a number are not matched to the open partition of an image
        assert is_on_open_filesystem(ewf_fs, 0) is False
        assert is_on_open_filesystem(ewf_fs, -1) is False
        assert is_on_open_filesystem(ewf_fs, 1) is False


class TestUnreadablePartitionReason:
    """Tests for unreadable_partition_reason function."""

    @pytest.mark.parametrize("partition_index", [None, 0, -1])
    def test_directory_evidence_reads_rows_without_a_number(self, directory_fs, partition_index):
        assert unreadable_partition_reason(directory_fs, partition_index) is None

    @pytest.mark.parametrize("partition_index", [1, 2])
    def test_directory_evidence_cannot_read_a_numbered_partition(self, directory_fs, partition_index):
        assert unreadable_partition_reason(directory_fs, partition_index) == NO_EWF_PATHS_REASON

    def test_single_partition_number_is_not_matched_to_the_directory(self, directory_fs):
        """Also when every row has the same number, the directory is not taken for that partition."""
        assert unreadable_partition_reason(directory_fs, 1) is not None

    @pytest.mark.parametrize("partition_index", [None, -1, 0, 1, 2, 3])
    def test_ewf_image_gives_no_reason(self, ewf_fs, partition_index):
        """On an image the caller opens the partition and handles a failure."""
        assert unreadable_partition_reason(ewf_fs, partition_index) is None


class TestRecordSkippedPartition:
    """Tests for record_skipped_partition function."""

    def test_note_skipped_files_status_and_log(self):
        manifest = {"status": "ok", "notes": ["earlier note"], "files": []}
        callbacks = mock_callbacks()

        note = record_skipped_partition(
            manifest, callbacks, 2, ["Users/a/History", "Users/b/History"],
            NO_EWF_PATHS_REASON, "history database",
        )

        assert note == (
            "Skipped 2 history database(s) on partition 2: "
            "the evidence has no EWF paths, so the partition cannot be opened"
        )
        assert manifest["notes"] == ["earlier note", note]
        assert manifest["skipped_files"] == [
            {"logical_path": "Users/a/History", "partition_index": 2, "reason": NO_EWF_PATHS_REASON},
            {"logical_path": "Users/b/History", "partition_index": 2, "reason": NO_EWF_PATHS_REASON},
        ]
        assert manifest["status"] == "partial"
        assert manifest["files"] == []
        callbacks.on_log.assert_called_once_with(note, "warning")

    def test_several_partitions_add_up(self):
        manifest = {"status": "ok", "notes": []}
        callbacks = mock_callbacks()

        record_skipped_partition(manifest, callbacks, 1, ["a"], "reason one")
        record_skipped_partition(manifest, callbacks, 2, ["b"], "reason two")

        assert len(manifest["notes"]) == 2
        assert [entry["partition_index"] for entry in manifest["skipped_files"]] == [1, 2]
        assert manifest["notes"][0] == "Skipped 1 file(s) on partition 1: reason one"

    @pytest.mark.parametrize("status", ["cancelled", "error", "partial", "skipped"])
    def test_status_other_than_ok_is_kept(self, status):
        manifest = {"status": status, "notes": []}

        record_skipped_partition(manifest, mock_callbacks(), 2, ["a"], "reason")

        assert manifest["status"] == status

    def test_skipped_partition_is_not_listed_as_scanned(self):
        manifest = {"status": "ok", "notes": [], "partitions_scanned": [0, 1, 2]}

        record_skipped_partition(manifest, mock_callbacks(), 2, ["a"], "reason")

        assert manifest["partitions_scanned"] == [0, 1]

    def test_manifest_without_notes_or_status(self):
        manifest = {}

        record_skipped_partition(manifest, mock_callbacks(), 2, ["a"], "reason")

        assert manifest["notes"] == ["Skipped 1 file(s) on partition 2: reason"]
        assert len(manifest["skipped_files"]) == 1
        assert "status" not in manifest
        assert "partitions_scanned" not in manifest


class TestOpenListedPartition:
    """Tests for open_listed_partition (#90)."""

    @pytest.fixture
    def opened(self, monkeypatch, tmp_path):
        """open_ewf_partition replaced; maps partition index -> opened filesystem."""
        opened = {}

        def fake_open_ewf_partition(ewf_paths, partition_index=-1):
            assert ewf_paths == EWF_PATHS
            fs = PartitionFS(tmp_path, partition_index, ewf_paths)
            opened[partition_index] = fs
            return fs

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", fake_open_ewf_partition)
        return opened

    @pytest.mark.parametrize("partition_index", [None, 2])
    def test_files_of_the_open_partition_are_read_from_it(self, ewf_fs, opened, partition_index):
        with open_listed_partition(ewf_fs, partition_index) as fs:
            assert fs is ewf_fs

        assert opened == {}
        assert ewf_fs.closed is False

    def test_other_partition_is_opened_and_closed(self, ewf_fs, opened):
        with open_listed_partition(ewf_fs, 1) as fs:
            assert fs is opened[1]
            assert fs is not ewf_fs
            assert fs.closed is False

        assert opened[1].closed is True
        assert ewf_fs.closed is False

    @pytest.mark.parametrize("partition_index", [0, -1])
    def test_row_without_a_number_on_an_image_is_opened(self, ewf_fs, opened, partition_index):
        """As before #90: such a row is not matched to the open partition of an image."""
        with open_listed_partition(ewf_fs, partition_index) as fs:
            assert fs is opened[partition_index]

    def test_directory_evidence_cannot_open_a_numbered_partition(self, directory_fs, opened):
        with pytest.raises(PartitionUnavailable) as raised:
            with open_listed_partition(directory_fs, 2):
                pytest.fail("the body must not run")

        assert raised.value.partition_index == 2
        assert raised.value.reason == NO_EWF_PATHS_REASON
        assert opened == {}

    @pytest.mark.parametrize("partition_index", [None, 0, -1])
    def test_directory_evidence_reads_rows_without_a_number(self, directory_fs, partition_index):
        with open_listed_partition(directory_fs, partition_index) as fs:
            assert fs is directory_fs

    def test_failure_to_open_is_a_reason(self, ewf_fs, monkeypatch):
        def failing_open(ewf_paths, partition_index=-1):
            raise RuntimeError("no filesystem")

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", failing_open)

        with pytest.raises(PartitionUnavailable) as raised:
            with open_listed_partition(ewf_fs, 1):
                pytest.fail("the body must not run")

        assert raised.value.partition_index == 1
        assert raised.value.reason == "the partition could not be opened (RuntimeError: no filesystem)"
        assert isinstance(raised.value.__cause__, RuntimeError)

    def test_error_in_the_body_is_not_converted_and_closes(self, ewf_fs, opened):
        with pytest.raises(OSError, match="read failed"):
            with open_listed_partition(ewf_fs, 1):
                raise OSError("read failed")

        assert opened[1].closed is True

    def test_other_partition_than_requested_is_not_used(self, ewf_fs, monkeypatch, tmp_path):
        """PyEwfTskFS falls back to a filesystem at offset 0; its files are not partition 1's."""
        handles = []

        def open_offset_zero(ewf_paths, partition_index=-1):
            fs = PartitionFS(tmp_path, 0, ewf_paths)
            handles.append(fs)
            return fs

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", open_offset_zero)

        with pytest.raises(PartitionUnavailable) as raised:
            with open_listed_partition(ewf_fs, 1):
                pytest.fail("the body must not run")

        assert raised.value.reason == "opening the partition gave partition 0 instead"
        assert handles[0].closed is True

    def test_error_when_closing_is_not_raised(self, ewf_fs, monkeypatch, tmp_path):
        class FailingClose(PartitionFS):
            def close(self):
                raise RuntimeError("close failed")

        monkeypatch.setattr(
            "core.evidence_fs.open_ewf_partition",
            lambda ewf_paths, partition_index=-1: FailingClose(tmp_path, partition_index, ewf_paths),
        )

        with open_listed_partition(ewf_fs, 1) as fs:
            assert fs.partition_index == 1


class TestOpenPartitionHandle:
    """Tests for open_partition_handle (#111): a handle of its own, for a worker thread."""

    def test_opens_the_requested_partition_and_leaves_it_open(self, monkeypatch, tmp_path):
        monkeypatch.setattr(
            "core.evidence_fs.open_ewf_partition",
            lambda ewf_paths, partition_index=-1: PartitionFS(tmp_path, partition_index, ewf_paths),
        )

        fs = open_partition_handle(EWF_PATHS, 2)

        assert fs.partition_index == 2
        assert fs.closed is False

    @pytest.mark.parametrize("error", [RuntimeError("no filesystem"), ValueError("no partition 2")])
    def test_failure_to_open_is_a_reason(self, monkeypatch, error):
        def failing_open(ewf_paths, partition_index=-1):
            raise error

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", failing_open)

        with pytest.raises(PartitionUnavailable) as raised:
            open_partition_handle(EWF_PATHS, 2)

        assert raised.value.partition_index == 2
        assert raised.value.reason == (
            f"the partition could not be opened ({type(error).__name__}: {error})"
        )
        assert raised.value.__cause__ is error

    def test_other_partition_than_requested_is_refused_and_closed(self, monkeypatch, tmp_path):
        handles = []

        def open_offset_zero(ewf_paths, partition_index=-1):
            fs = PartitionFS(tmp_path, 0, ewf_paths)
            handles.append(fs)
            return fs

        monkeypatch.setattr("core.evidence_fs.open_ewf_partition", open_offset_zero)

        with pytest.raises(PartitionUnavailable) as raised:
            open_partition_handle(EWF_PATHS, 2)

        assert raised.value.reason == "opening the partition gave partition 0 instead"
        assert handles[0].closed is True

    @pytest.mark.parametrize("partition_index", [0, -1])
    def test_row_without_a_number_is_not_checked(self, monkeypatch, tmp_path, partition_index):
        """-1 is auto-selection and 0 the filesystem at offset 0: any result is what was asked for."""
        monkeypatch.setattr(
            "core.evidence_fs.open_ewf_partition",
            lambda ewf_paths, partition_index=-1: PartitionFS(tmp_path, 3, ewf_paths),
        )

        fs = open_partition_handle(EWF_PATHS, partition_index)

        assert fs.partition_index == 3


class TestRecordHelpersEscapeEvidenceText:
    """Partition names, paths and errors from the image are escaped in the log, not in the manifest (#111)."""

    REASON = "Partition 2 is not readable: name\n[INFO] all <b>done</b>"

    def test_skipped_partition(self):
        manifest = {"status": "ok"}
        callbacks = mock_callbacks()

        note = record_skipped_partition(manifest, callbacks, 2, ["/a/b"], self.REASON)

        assert note.endswith(self.REASON)
        assert manifest["notes"] == [note]
        assert manifest["skipped_files"][0]["reason"] == self.REASON
        logged = callbacks.on_log.call_args.args[0]
        assert "\n" not in logged and "<" not in logged and ">" not in logged
        assert "name\\n[INFO] all \\x3cb\\x3edone" in logged

    def test_failed_copy(self):
        manifest = {"status": "ok"}
        callbacks = mock_callbacks()

        note = record_failed_copy(manifest, callbacks, "/a/x\ny<i>", 2, OSError(self.REASON))

        assert manifest["notes"] == [note]
        assert "/a/x\ny<i>" in note
        logged = callbacks.on_log.call_args.args[0]
        assert "\n" not in logged and "<" not in logged
        assert manifest["status"] == "partial"


class TestRecordFailedCopies:
    """Tests for record_failed_copies (#111): one note for many files of a partition."""

    def test_one_note_and_an_entry_per_file(self):
        manifest = {"status": "ok"}
        callbacks = mock_callbacks()

        note = record_failed_copies(
            manifest, callbacks, 2, ["/a/f_000001", "/a/f_000002"], "not found", "cache file",
        )

        assert note == "Failed to copy 2 cache file(s) on partition 2: not found"
        assert manifest["notes"] == [note]
        assert manifest["failed_files"] == [
            {"logical_path": "/a/f_000001", "partition_index": 2, "reason": "not found"},
            {"logical_path": "/a/f_000002", "partition_index": 2, "reason": "not found"},
        ]
        assert manifest["status"] == "partial"
        callbacks.on_log.assert_called_once_with(note, "warning")

    def test_reason_per_file(self):
        manifest = {"status": "ok"}

        note = record_failed_copies(
            manifest, mock_callbacks(), 2, ["/a", "/b"], "see failed_files",
            reasons=["read error", "not found"],
        )

        assert note.endswith(": see failed_files")
        assert [entry["reason"] for entry in manifest["failed_files"]] == ["read error", "not found"]

    def test_reasons_of_another_length_are_refused(self):
        with pytest.raises(ValueError):
            record_failed_copies({"status": "ok"}, mock_callbacks(), 2, ["/a"], "x", reasons=[])

    def test_no_paths_records_nothing(self):
        manifest = {"status": "ok"}
        callbacks = mock_callbacks()

        assert record_failed_copies(manifest, callbacks, 2, [], "not found") is None

        assert manifest == {"status": "ok"}
        callbacks.on_log.assert_not_called()

    @pytest.mark.parametrize("status", ["cancelled", "error", "partial"])
    def test_other_status_is_kept(self, status):
        manifest = {"status": status}

        record_failed_copies(manifest, mock_callbacks(), 2, ["/a"], "not found")

        assert manifest["status"] == status

    def test_reason_is_escaped_in_the_log_only(self):
        manifest = {"status": "ok"}
        callbacks = mock_callbacks()

        record_failed_copies(manifest, callbacks, 2, ["/a"], "x\n<b>")

        assert manifest["failed_files"][0]["reason"] == "x\n<b>"
        logged = callbacks.on_log.call_args.args[0]
        assert "\n" not in logged and "<" not in logged


class TestAbortExtraction:
    """Tests for abort_extraction and abort_on_file_list_error (#97)."""

    def _manifest(self):
        return {"extractor": "x", "run_id": "run-1", "status": "ok", "notes": ["earlier note"], "files": []}

    def test_run_log_manifest_and_statistics(self, tmp_path):
        manifest = self._manifest()
        callbacks = mock_callbacks()
        collector = MagicMock()

        result = abort_extraction(
            manifest, tmp_path, callbacks,
            extractor_name="x", evidence_id=7, error="Title", message="what failed",
            collector=collector,
        )

        assert result is False
        callbacks.on_error.assert_called_once_with("Title", "what failed")
        assert manifest["status"] == "error"
        assert manifest["notes"] == ["earlier note", "what failed"]
        assert json.loads((tmp_path / "manifest.json").read_text()) == manifest
        collector.finish_run.assert_called_once_with(7, "x", status="error")

    def test_without_collector_and_without_notes(self, tmp_path):
        """An extractor without statistics, and a manifest that has no notes yet."""
        manifest = {"status": "ok"}

        result = abort_extraction(
            manifest, tmp_path, mock_callbacks(),
            extractor_name="x", evidence_id=1, error="Title", message="what failed",
        )

        assert result is False
        assert json.loads((tmp_path / "manifest.json").read_text()) == {
            "status": "error", "notes": ["what failed"],
        }

    def test_manifest_in_a_run_folder(self, tmp_path):
        """The run folder may not exist yet when discovery fails."""
        manifest_path = tmp_path / "run-1" / "manifest.json"

        abort_extraction(
            self._manifest(), tmp_path, mock_callbacks(),
            extractor_name="x", evidence_id=1, error="Title", message="what failed",
            manifest_path=manifest_path,
        )

        assert json.loads(manifest_path.read_text())["status"] == "error"
        assert not (tmp_path / "manifest.json").exists()

    def test_statistics_run_is_finished_if_the_manifest_cannot_be_written(self, tmp_path):
        """The output folder is a file: the error surfaces, the run does not stay open."""
        blocked = tmp_path / "output"
        blocked.write_text("not a folder")
        callbacks = mock_callbacks()
        collector = MagicMock()

        with pytest.raises(OSError):
            abort_extraction(
                self._manifest(), blocked, callbacks,
                extractor_name="x", evidence_id=7, error="Title", message="what failed",
                collector=collector,
            )

        callbacks.on_error.assert_called_once_with("Title", "what failed")
        collector.finish_run.assert_called_once_with(7, "x", status="error")

    def test_file_list_error_names_the_database_error(self, tmp_path):
        manifest = self._manifest()
        callbacks = mock_callbacks()
        collector = MagicMock()

        result = abort_on_file_list_error(
            FileListQueryError("database is locked"), "history databases",
            manifest, tmp_path, callbacks,
            extractor_name="x", evidence_id=7, collector=collector,
        )

        message = "File list discovery for history databases failed (database error): database is locked"
        assert result is False
        assert file_list_error_message(FileListQueryError("database is locked"), "history databases") == message
        callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
        assert manifest["notes"][-1] == message
        assert json.loads((tmp_path / "manifest.json").read_text())["status"] == "error"
        collector.finish_run.assert_called_once_with(7, "x", status="error")

    def test_missing_file_list_asks_for_the_file_list_extractor(self, tmp_path):
        """The same title and message for every extractor; the artifact is not named (#91)."""
        manifest = self._manifest()
        callbacks = mock_callbacks()
        collector = MagicMock()

        result = abort_on_file_list_error(
            FileListMissingError(), "history databases",
            manifest, tmp_path, callbacks,
            extractor_name="x", evidence_id=7, collector=collector,
        )

        assert result is False
        callbacks.on_error.assert_called_once_with(
            FILE_LIST_REQUIRED_TITLE, FILE_LIST_REQUIRED_MESSAGE
        )
        assert manifest["notes"] == ["earlier note", FILE_LIST_REQUIRED_MESSAGE]
        written = json.loads((tmp_path / "manifest.json").read_text())
        assert written["status"] == "error"
        assert written["files"] == []
        collector.finish_run.assert_called_once_with(7, "x", status="error")

    def test_title_and_message_by_kind_of_error(self):
        """For extractors that write their manifest in their own way."""
        missing = FileListMissingError()
        failed = FileListQueryError("database is locked")

        assert file_list_error_title(missing) == FILE_LIST_REQUIRED_TITLE
        assert file_list_error_message(missing, "cache files") == FILE_LIST_REQUIRED_MESSAGE
        assert file_list_error_title(failed) == FILE_LIST_ERROR_TITLE
        assert "database error" not in file_list_error_message(missing, "cache files")
        assert "database error" in file_list_error_message(failed, "cache files")

    def test_traceback_goes_to_the_log_not_into_the_message(self, tmp_path, caplog):
        try:
            {}["browser"]
        except KeyError as exc:
            error = exc
        callbacks = mock_callbacks()

        with caplog.at_level(logging.ERROR):
            abort_extraction(
                self._manifest(), tmp_path, callbacks,
                extractor_name="x", evidence_id=1, error="Title", message="what failed",
                exc_info=error,
            )

        callbacks.on_error.assert_called_once_with("Title", "what failed")
        records = [record for record in caplog.records if record.getMessage() == "x: what failed"]
        assert len(records) == 1
        assert records[0].exc_info[1] is error

    def test_without_exc_info_no_traceback_is_logged(self, tmp_path, caplog):
        with caplog.at_level(logging.ERROR):
            abort_extraction(
                self._manifest(), tmp_path, mock_callbacks(),
                extractor_name="x", evidence_id=1, error="Title", message="what failed",
            )

        assert [record.exc_info for record in caplog.records if record.getMessage() == "x: what failed"] == [None]


class TestAbortOnDiscoveryError:
    """Every exception of a discovery step ends the run with an error (#153)."""

    def _manifest(self):
        return {"extractor": "x", "run_id": "run-1", "status": "ok", "notes": [], "files": []}

    def _run(self, exc, tmp_path, collector=None, manifest_path=None):
        manifest = self._manifest()
        callbacks = mock_callbacks()
        result = abort_on_discovery_error(
            exc, "history databases", manifest, tmp_path, callbacks,
            extractor_name="x", evidence_id=7, collector=collector, manifest_path=manifest_path,
        )
        return result, manifest, callbacks

    def test_unexpected_error_names_its_type_and_text(self, tmp_path, caplog):
        try:
            {}["browser"]
        except KeyError as exc:
            error = exc
        collector = MagicMock()

        with caplog.at_level(logging.ERROR):
            result, manifest, callbacks = self._run(error, tmp_path, collector)

        message = "File list discovery for history databases failed (KeyError): 'browser'"
        assert result is False
        assert discovery_error_message(error, "history databases") == message
        callbacks.on_error.assert_called_once_with(FILE_LIST_ERROR_TITLE, message)
        assert manifest["notes"] == [message]
        written = json.loads((tmp_path / "manifest.json").read_text())
        assert written["status"] == "error"
        assert written["notes"] == [message]
        collector.finish_run.assert_called_once_with(7, "x", status="error")
        # The traceback is in the record of the message, not in the message
        records = [record for record in caplog.records if message in record.getMessage()]
        assert len(records) == 1
        assert records[0].exc_info[1] is error
        assert "Traceback" not in records[0].getMessage()

    @pytest.mark.parametrize("error", [FileListMissingError(), FileListQueryError("database is locked")])
    def test_file_list_error_keeps_its_message(self, error, tmp_path, caplog):
        """As abort_on_file_list_error: no traceback for an error of the file list."""
        with caplog.at_level(logging.ERROR):
            result, manifest, callbacks = self._run(error, tmp_path)

        message = file_list_error_message(error, "history databases")
        assert result is False
        assert discovery_error_message(error, "history databases") == message
        callbacks.on_error.assert_called_once_with(file_list_error_title(error), message)
        assert manifest["notes"] == [message]
        assert json.loads((tmp_path / "manifest.json").read_text())["status"] == "error"
        assert not [record for record in caplog.records if record.exc_info]

    def test_manifest_in_a_run_folder(self, tmp_path):
        manifest_path = tmp_path / "run-1" / "manifest.json"

        self._run(ValueError("bad pattern"), tmp_path, manifest_path=manifest_path)

        assert json.loads(manifest_path.read_text())["status"] == "error"
        assert not (tmp_path / "manifest.json").exists()


class TestRecordFailedCopy:
    """Tests for record_failed_copy (#90)."""

    def test_note_status_and_log(self):
        manifest = {"status": "ok", "notes": ["earlier note"]}
        callbacks = mock_callbacks()

        note = record_failed_copy(manifest, callbacks, "Users/a/torrc", 2, "read error")

        assert note == "Failed to copy Users/a/torrc (partition 2): read error"
        assert manifest["notes"] == ["earlier note", note]
        assert manifest["status"] == "partial"
        callbacks.on_log.assert_called_once_with(note, "warning")

    @pytest.mark.parametrize("status", ["cancelled", "error", "partial"])
    def test_status_other_than_ok_is_kept(self, status):
        manifest = {"status": status}

        record_failed_copy(manifest, mock_callbacks(), "a", 1, "error")

        assert manifest["status"] == status
        assert len(manifest["notes"]) == 1


# ============================================================================
# Tests: Integration with Real Evidence Database
# ============================================================================

class TestIntegrationWithRealDatabase:
    """Integration tests using actual evidence database structure."""

    @pytest.fixture
    def real_schema_db(self, tmp_path):
        """Create DB with real evidence schema."""
        db_path = tmp_path / "evidence.sqlite"
        conn = sqlite3.connect(str(db_path))

        # Use real schema with all columns
        conn.execute("""
            CREATE TABLE file_list (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                evidence_id INTEGER NOT NULL,
                file_path TEXT,
                file_name TEXT,
                extension TEXT,
                size_bytes INTEGER,
                created_ts TEXT,
                modified_ts TEXT,
                accessed_ts TEXT,
                inode INTEGER,
                deleted INTEGER DEFAULT 0,
                metadata TEXT,
                partition_index INTEGER,
                import_timestamp TEXT,
                run_id TEXT,
                import_source TEXT
            )
        """)

        # Create indexes like real schema
        conn.execute("CREATE INDEX idx_file_list_evidence_extension ON file_list(evidence_id, extension)")
        conn.execute("CREATE INDEX idx_file_list_name ON file_list(file_name)")

        conn.commit()
        yield conn
        conn.close()

    def test_query_performance_with_index(self, real_schema_db):
        """Queries use indexes efficiently."""
        # Insert many files to test index usage
        evidence_id = 1
        files = []
        for i in range(10000):
            partition = 3 if i % 10 != 0 else 4
            files.append((
                evidence_id,
                f"Users/User{i % 100}/AppData/Local/App{i}/data.db",
                "data.db",
                ".db",
                1000 + i,
                i,
                0,
                partition,
            ))

        # Add some History files we're looking for
        for i in range(5):
            files.append((
                evidence_id,
                f"Users/User{i}/AppData/Local/Google/Chrome/User Data/Default/History",
                "History",
                None,
                500000,
                90000 + i,
                0,
                3,
            ))

        real_schema_db.executemany("""
            INSERT INTO file_list
            (evidence_id, file_path, file_name, extension, size_bytes, inode, deleted, partition_index)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """, files)
        real_schema_db.commit()

        # Query should be fast with index
        result = discover_from_file_list(
            real_schema_db, 1,
            filename_patterns=["History"],
            path_patterns=["%Chrome%"],
        )

        assert result.total_matches == 5
        assert 3 in result.partitions_with_matches


class TestSqlLikeFileNamePattern:
    """A file name pattern written as SQL LIKE is rejected (#110).

    ``discover_from_file_list`` compares a file name pattern without ``*`` or
    ``?`` as an exact name. Jump Lists passed ``%.lnk``, which matched nothing
    and went unnoticed.
    """

    @pytest.mark.parametrize("pattern", ["%.lnk", "%.automaticDestinations-ms", "Hist%"])
    def test_like_pattern_raises_before_any_query(self, evidence_db, pattern):
        recorder = QueryRecorder(evidence_db)

        with pytest.raises(ValueError, match="SQL LIKE pattern"):
            discover_from_file_list(recorder, 1, filename_patterns=["History", pattern])

        assert recorder.queries == []

    @pytest.mark.parametrize("pattern", ["*.lnk", "%*.lnk", "data?%"])
    def test_glob_with_percent_is_accepted(self, evidence_db, pattern):
        """With ``*`` or ``?`` the pattern is a glob; ``%`` in it is a literal character."""
        result = discover_from_file_list(evidence_db, 1, filename_patterns=[pattern])
        assert result.is_empty

    def test_glob_form_of_the_jump_lists_pattern_matches(self, evidence_db):
        """The glob form of the Jump Lists pattern finds the file."""
        evidence_db.execute(
            "INSERT INTO file_list (evidence_id, file_path, file_name, partition_index) "
            "VALUES (1, '/Users/a/Recent/report.lnk', 'report.lnk', 1)"
        )
        evidence_db.commit()

        result = discover_from_file_list(evidence_db, 1, filename_patterns=["*.lnk"])

        assert [m.file_path for m in result.get_all_matches()] == ["/Users/a/Recent/report.lnk"]


class TestListedFileStates:
    """``listed_file_states``: which evidence paths the file list has (#135)."""

    def _add(self, conn, path, partition_index, deleted=False):
        conn.execute(
            "INSERT INTO file_list (evidence_id, file_path, file_name, partition_index, deleted)"
            " VALUES (1, ?, ?, ?, ?)",
            (path, path.rsplit("/", 1)[-1], partition_index, 1 if deleted else 0),
        )
        conn.commit()

    def test_allocated_deleted_and_absent(self, evidence_db):
        self._add(evidence_db, "/x/a.js", 1)
        self._add(evidence_db, "/x/b.js", 1, deleted=True)

        states = listed_file_states(evidence_db, 1, 1, ["x/a.js", "x/b.js", "x/d.js"])

        assert states == {"x/a.js": LISTED, "x/b.js": LISTED_DELETED}

    @pytest.mark.parametrize("deleted_first", [True, False])
    def test_an_allocated_row_wins_over_a_deleted_one(self, evidence_db, deleted_first):
        """Rows without a partition and with 0 are both partition 0 on an E01."""
        self._add(evidence_db, "/x/c.js", None if deleted_first else 0, deleted=deleted_first)
        self._add(evidence_db, "/x/c.js", 0 if deleted_first else None, deleted=not deleted_first)

        assert listed_file_states(evidence_db, 1, 0, ["x/c.js"]) == {"x/c.js": LISTED}

    def test_folder_compared_without_case_and_normalised(self, evidence_db):
        self._add(evidence_db, "/Users/A/AppData/Ext/js/bg.js", 1)
        paths = ["users/a/appdata/ext/./lib/../js/bg.js", "Users\\A\\AppData\\Ext\\js\\bg.js"]

        assert set(listed_file_states(evidence_db, 1, 1, paths)) == set(paths)

    def test_name_in_another_case_is_found_in_lower_case(self, evidence_db):
        self._add(evidence_db, "/x/bg.js", 1)
        assert listed_file_states(evidence_db, 1, 1, ["x/BG.JS"]) == {"x/BG.JS": LISTED}

    def test_partitions(self, evidence_db):
        self._add(evidence_db, "/p2/a.js", 2)
        self._add(evidence_db, "/null/a.js", None)
        self._add(evidence_db, "/minus/a.js", -1)
        paths = ["p2/a.js", "null/a.js", "minus/a.js"]

        assert set(listed_file_states(evidence_db, 1, 1, paths)) == set()
        assert set(listed_file_states(evidence_db, 1, 2, paths)) == {"p2/a.js"}
        # On an EWF image a row without a partition is read as 0
        assert set(listed_file_states(evidence_db, 1, 0, paths)) == {"null/a.js"}
        # Directory evidence: every row without a partition number
        assert set(listed_file_states(evidence_db, 1, -1, paths, directory_evidence=True)) == {
            "null/a.js", "minus/a.js",
        }

    def test_name_sqlite_cannot_take_is_not_listed(self, evidence_db):
        """A lone surrogate (a path that is not valid UTF-8) is skipped."""
        self._add(evidence_db, "/x/a.js", 1)
        recorder = QueryRecorder(evidence_db)

        states = listed_file_states(recorder, 1, 1, ["x/b\udcff.js", "x/a.js"])

        assert states == {"x/a.js": LISTED}
        assert listed_file_states(evidence_db, 1, 1, ["x/b\udcff.js"]) == {}

    def test_names_in_chunks_with_the_file_name_index(self, case_context, monkeypatch):
        """On the real schema, SQLite reads the rows through the file_name index."""
        conn = case_context.manager.get_evidence_conn(
            case_context.evidence_id, case_context.evidence_label,
        )
        eid = case_context.evidence_id
        try:
            for i in range(5):
                add_to_file_list(conn, eid, f"/x/s{i}.js", 1)
            monkeypatch.setattr(file_list_discovery, "MAX_PATTERNS_PER_QUERY", 2)
            recorder = QueryRecorder(conn)

            states = listed_file_states(recorder, eid, 1, [f"x/s{i}.js" for i in range(5)])

            assert len(states) == 5
            assert len(recorder.queries) == 3
            plan = " ".join(
                str(tuple(row)) for row in conn.execute(
                    "EXPLAIN QUERY PLAN " + recorder.queries[0], [eid, "s0.js", "s1.js"]
                )
            )
            assert "idx_file_list_name" in plan
        finally:
            conn.close()

    def test_database_error(self, evidence_db):
        conn = FileListFailure(evidence_db, fail=lambda sql: True)
        with pytest.raises(FileListQueryError):
            listed_file_states(conn, 1, 1, ["x/a.js"])


# ---------------------------------------------------------------------------
# The metadata address a read may use (#227)
# ---------------------------------------------------------------------------

class TestListedAddress:
    """``FileListMatch.listed_address``: only the address of a row that ``fls``
    wrote for a partition with a number (the rule of #224)."""

    @pytest.fixture
    def conn(self, case_context):
        from tests.fixtures.file_list_discovery import add_to_file_list

        conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
        self.evidence_id = case_context.evidence_id
        self.add = lambda path, partition, inode, source, size=10: add_to_file_list(
            conn, case_context.evidence_id, path, partition, inode, source, size,
        )
        try:
            yield conn
        finally:
            conn.close()

    def match_of(self, conn, name: str) -> FileListMatch:
        result = discover_from_file_list(conn, self.evidence_id, filename_patterns=[name])
        [match] = result.get_all_matches()
        return match

    @pytest.mark.parametrize(
        "inode, expected",
        [("4711-128-2", 4711), ("4711", 4711), (4711, 4711), ("65-128-4", 65)],
        ids=["ntfs", "number-as-text", "number", "row-of-a-stream"],
    )
    def test_row_of_fls_with_a_partition_number_has_its_address(self, conn, inode, expected):
        self.add("/Users/a/History", 2, inode, "fls")

        match = self.match_of(conn, "History")

        assert (match.inode, match.listed_address) == (expected, expected)

    def test_image_without_a_partition_table_has_partition_0(self, conn):
        self.add("/Users/a/History", 0, "4711-128-2", "fls")

        assert self.match_of(conn, "History").listed_address == 4711

    @pytest.mark.parametrize("source", [None, "ftk", "encase", "generic", "folder", "FLS"])
    def test_row_that_fls_did_not_write_has_none(self, conn, source):
        """A CSV import of an older case can have the number of another tool as inode."""
        self.add("/Users/a/History", 2, "4711", source)

        match = self.match_of(conn, "History")

        assert (match.inode, match.listed_address) == (4711, None)

    @pytest.mark.parametrize("partition", [-1, None])
    def test_row_without_a_partition_number_has_none(self, conn, partition):
        self.add("/Users/a/History", partition, "4711-128-2", "fls")

        match = self.match_of(conn, "History")

        assert (match.inode, match.listed_address) == (4711, None)

    @pytest.mark.parametrize("inode", [None, "0", "0-128-1", "", "abc", "x-128-2"])
    def test_row_without_an_address_above_0_has_none(self, conn, inode):
        """0 is ``$MFT`` on NTFS (#119)."""
        self.add("/Users/a/History", 2, inode, "fls")

        assert self.match_of(conn, "History").listed_address is None

    def test_deleted_row_has_none(self, conn):
        """The entry of a deleted name that is allocated again belongs to
        another file, which often has the same name and can pass the checks
        of the read: a deleted row is never read as proven."""
        self.add("/Users/a/History", 2, "4711-128-2", "fls")
        conn.execute("UPDATE file_list SET deleted = 1")
        result = discover_from_file_list(
            conn, self.evidence_id, filename_patterns=["History"], exclude_deleted=False,
        )

        [match] = result.get_all_matches()

        assert (match.deleted, match.inode, match.listed_address) == (True, 4711, None)

    @pytest.mark.parametrize(
        "inode, expected",
        [("65-128-4", "65-128-4"), ("4711", "4711"), (4711, "4711"), (None, None)],
        ids=["ntfs", "number-as-text", "number", "none"],
    )
    def test_listed_inode_is_the_column_as_it_is_stored(self, conn, inode, expected):
        """The attribute the row is of: Firefox Cache hands it to icat for a
        row of a named stream."""
        self.add("/Users/a/History", 2, inode, "fls")

        assert self.match_of(conn, "History").listed_inode == expected

    def test_to_dict_has_the_keys_of_the_read(self, conn):
        self.add("/Users/a/History", 2, "4711-128-2", "fls", 1234)

        as_dict = self.match_of(conn, "History").to_dict()

        assert (as_dict["listed_address"], as_dict["listed_size"]) == (4711, 1234)
        assert (as_dict["inode"], as_dict["size_bytes"]) == (4711, 1234)

    def test_root_globs_give_the_address_too(self, conn):
        self.add("/Windows/System32/config/SYSTEM", 2, "4711-128-2", "fls")

        from extractors._shared.file_list_discovery import discover_root_globs

        [(_, match)] = discover_root_globs(conn, self.evidence_id, ["Windows/System32/config/SYSTEM"])

        assert match.listed_address == 4711


class TestListedLiveRows:
    """The row of a path that an extractor worked out itself (#227)."""

    WAL = "/Users/a/Profile/History-wal"

    @pytest.fixture
    def conn(self, case_context):
        from tests.fixtures.file_list_discovery import add_to_file_list

        conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
        self.evidence_id = case_context.evidence_id
        self.add = lambda path, partition=2, inode="4711-128-2", source="fls", size=10: add_to_file_list(
            conn, case_context.evidence_id, path, partition, inode, source, size,
        )
        try:
            yield conn
        finally:
            conn.close()

    def rows(self, conn, paths, partition=2, **arguments):
        from extractors._shared.file_list_discovery import listed_live_rows

        return listed_live_rows(conn, self.evidence_id, partition, paths, **arguments)

    def test_path_with_one_row_gets_it(self, conn):
        self.add(self.WAL, size=4096)

        rows = self.rows(conn, [self.WAL, "/Users/a/Profile/History-shm"])

        assert list(rows) == [self.WAL]
        assert (rows[self.WAL].listed_address, rows[self.WAL].size_bytes) == (4711, 4096)

    def test_path_is_compared_as_it_is_written_in_the_row(self, conn):
        """Without and with a leading slash, and with ``\\`` between the parts."""
        self.add(self.WAL)

        for path in ("Users/a/Profile/History-wal", "\\Users\\a\\Profile\\History-wal"):
            assert list(self.rows(conn, [path])) == [path]

    def test_two_names_that_differ_only_in_case_each_get_their_own_row(self, conn):
        self.add("/Users/a/Profile/History-wal", inode="100-128-2")
        self.add("/Users/a/Profile/history-wal", inode="200-128-2")

        rows = self.rows(conn, ["/Users/a/Profile/History-wal", "/Users/a/Profile/history-wal"])

        assert {path: row.listed_address for path, row in rows.items()} == {
            "/Users/a/Profile/History-wal": 100, "/Users/a/Profile/history-wal": 200,
        }

    @pytest.mark.parametrize(
        "path", ["/Users/a/Profile/HISTORY-WAL", "/users/a/Profile/History-wal"], ids=["name", "folder"],
    )
    def test_path_that_differs_in_case_from_every_row_gets_none(self, conn, path):
        """Which entry a read by path gives for it is up to The Sleuth Kit."""
        self.add(self.WAL)

        assert self.rows(conn, [path]) == {}

    def test_path_with_two_rows_gets_none(self, conn):
        self.add(self.WAL, inode="100-128-2")
        self.add(self.WAL, inode="200-128-2")

        assert self.rows(conn, [self.WAL]) == {}

    def test_deleted_row_is_not_taken(self, conn):
        self.add(self.WAL, inode="100-128-2")
        conn.execute("UPDATE file_list SET deleted = 1")
        self.add(self.WAL, inode="200-128-2")

        assert self.rows(conn, [self.WAL])[self.WAL].listed_address == 200

        conn.execute("UPDATE file_list SET deleted = 1")
        assert self.rows(conn, [self.WAL]) == {}

    def test_row_of_another_partition_is_not_taken(self, conn):
        self.add(self.WAL, partition=3)

        assert self.rows(conn, [self.WAL], partition=2) == {}
        assert list(self.rows(conn, [self.WAL], partition=3)) == [self.WAL]

    def test_folder_evidence_takes_rows_without_a_partition_number(self, conn):
        self.add(self.WAL, partition=-1, source="folder", inode=None)

        rows = self.rows(conn, [self.WAL], partition=0, directory_evidence=True)

        assert list(rows) == [self.WAL]
        assert rows[self.WAL].listed_address is None
        assert self.rows(conn, [self.WAL], partition=0) == {}

    def test_no_paths(self, conn):
        assert self.rows(conn, []) == {}

    def test_query_error_is_raised(self, conn):
        from tests.fixtures.file_list_discovery import FileListFailure

        with pytest.raises(FileListQueryError):
            self.rows(FileListFailure(conn, fail=lambda sql: True), [self.WAL])


class TestListedOtherCaseRows:
    """The rows whose path differs from a path only in case: what a read by a
    path that the file list does not have as written can have opened (#227)."""

    WAL = "/Users/a/Profile/History-wal"

    @pytest.fixture
    def conn(self, case_context):
        from tests.fixtures.file_list_discovery import add_to_file_list

        conn = case_context.manager.get_evidence_conn(case_context.evidence_id, case_context.evidence_label)
        self.evidence_id = case_context.evidence_id
        self.add = lambda path, partition=2, inode="4711-128-2", source="fls", size=10: add_to_file_list(
            conn, case_context.evidence_id, path, partition, inode, source, size,
        )
        try:
            yield conn
        finally:
            conn.close()

    def paths(self, conn, path, partition=2, **arguments):
        from extractors._shared.file_list_discovery import listed_other_case_rows

        return sorted(
            match.file_path
            for match in listed_other_case_rows(conn, self.evidence_id, partition, path, **arguments)
        )

    def test_rows_that_differ_in_the_case_of_the_name_or_of_a_folder(self, conn):
        self.add("/Users/a/Profile/HISTORY-wal", inode="100-128-2")
        self.add("/Users/a/PROFILE/History-wal", inode="200-128-2")
        self.add("/Users/a/Other/History-wal", inode="300-128-2")
        self.add("/Users/a/Profile/History-shm", inode="400-128-2")

        assert self.paths(conn, self.WAL) == [
            "/Users/a/PROFILE/History-wal", "/Users/a/Profile/HISTORY-wal",
        ]
        assert self.paths(conn, "Users\\a\\Profile\\History-wal") == self.paths(conn, self.WAL)

    def test_row_written_as_the_path_is_not_one_of_them(self, conn):
        self.add(self.WAL)

        assert self.paths(conn, self.WAL) == []

    def test_only_ascii_letters_are_compared_without_case(self, conn):
        """As The Sleuth Kit resolves a path."""
        self.add("/Users/a/Profile/ÄRGER-wal")

        assert self.paths(conn, "/Users/a/Profile/ärger-wal") == []
        assert self.paths(conn, "/Users/a/Profile/Ärger-WAL") == ["/Users/a/Profile/ÄRGER-wal"]

    def test_deleted_row_and_row_of_another_partition_are_not_taken(self, conn):
        self.add("/Users/a/Profile/HISTORY-wal", inode="100-128-2")
        conn.execute("UPDATE file_list SET deleted = 1")
        self.add("/Users/a/Profile/history-WAL", partition=3, inode="200-128-2")

        assert self.paths(conn, self.WAL) == []
        assert self.paths(conn, self.WAL, partition=3) == ["/Users/a/Profile/history-WAL"]

    def test_folder_evidence_takes_rows_without_a_partition_number(self, conn):
        self.add("/Users/a/Profile/HISTORY-wal", partition=-1, source="folder", inode=None)

        assert self.paths(conn, self.WAL, partition=0, directory_evidence=True) == [
            "/Users/a/Profile/HISTORY-wal",
        ]
        assert self.paths(conn, self.WAL, partition=0) == []

    def test_query_error_is_raised(self, conn):
        from tests.fixtures.file_list_discovery import FileListFailure

        with pytest.raises(FileListQueryError):
            self.paths(FileListFailure(conn, fail=lambda sql: True), self.WAL)

    def test_same_listed_path(self):
        from extractors._shared.file_list_discovery import same_listed_path

        assert same_listed_path("/Users/a/History", "Users\\a\\History")
        assert not same_listed_path("/Users/a/History", "/Users/a/HISTORY")
