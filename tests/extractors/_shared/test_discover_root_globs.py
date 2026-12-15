"""``discover_root_globs``: file list search with patterns that start at the root (issue #93).

Registry Reader, DPAPI Decrypt and macOS Plist Reader look for files at fixed
places below the root of a partition (``Windows/System32/config/SYSTEM``,
``Users/*/NTUSER.DAT``). The path patterns of ``discover_from_file_list``
match anywhere in a path; these patterns are compared with the whole path,
segment by segment and without case, on every partition.
"""
from __future__ import annotations

import pytest

from extractors._shared.file_list_discovery import (
    FileListQueryError,
    discover_root_globs,
)
from extractors.system.dpapi_decrypt._collector import (
    DPAPI_PROTECT_PATTERN,
    HIVE_PATTERNS,
    chromium_local_state_patterns,
)
from extractors.system.macos_plist.extractor import PLIST_SEARCH_PATTERNS
from extractors.system.registry.worker import STANDARD_HIVE_PATTERNS
from tests.fixtures.file_list_discovery import FileListFailure, add_to_file_list

SYSTEM = "Windows/System32/config/SYSTEM"
NTUSER = "Users/*/NTUSER.DAT"


@pytest.fixture
def evidence_id(case_context):
    return case_context.evidence_id


@pytest.fixture
def listed(evidence_db, evidence_id):
    """Add paths to the file list: ``listed(path, ...)`` on partition 1, or ``partition=n``."""

    def add(*paths, partition=1):
        for path in paths:
            add_to_file_list(evidence_db, evidence_id, path, partition)

    return add


@pytest.fixture
def find(evidence_db, evidence_id):
    """Run the search; returns ``(pattern, partition, path)`` for every match."""

    def run(patterns, **kwargs):
        return [
            (pattern, match.partition_index, match.file_path)
            for pattern, match in discover_root_globs(evidence_db, evidence_id, patterns, **kwargs)
        ]

    return run


def paths_of(result):
    return [path for _pattern, _partition, path in result]


# ---------------------------------------------------------------------------
# A pattern starts at the root
# ---------------------------------------------------------------------------

class TestRootAnchoring:
    def test_hive_below_windows_old_is_not_matched(self, listed, find):
        listed(
            "/Windows/System32/config/SYSTEM",
            "/Windows.old/Windows/System32/config/SYSTEM",
        )

        assert find([SYSTEM]) == [(SYSTEM, 1, "/Windows/System32/config/SYSTEM")]

    def test_only_windows_old_gives_no_match(self, listed, find):
        listed("/Windows.old/Windows/System32/config/SYSTEM")

        assert find([SYSTEM]) == []

    def test_user_folder_below_another_folder_is_not_matched(self, listed, find):
        listed(
            "/Users/alice/NTUSER.DAT",
            "/Backup/Users/alice/NTUSER.DAT",
            "/Windows.old/Users/alice/NTUSER.DAT",
        )

        assert paths_of(find([NTUSER])) == ["/Users/alice/NTUSER.DAT"]

    def test_file_below_the_pattern_path_is_not_matched(self, listed, find):
        listed(
            "/Windows/System32/config/RegBack/SYSTEM",
            "/Windows/System32/config/SYSTEM/SYSTEM",
            "/Windows/System32/config/SYSTEM.LOG1",
            "/Windows/System32/SYSTEM",
        )

        assert find([SYSTEM]) == []

    def test_name_that_only_starts_or_ends_like_the_pattern(self, listed, find):
        # The SQL search is broader than the pattern (LIKE '%Windows/...')
        listed(
            "/MyWindows/System32/config/SYSTEM",
            "/Windows/System32/config/SYSTEM",
        )

        assert paths_of(find([SYSTEM])) == ["/Windows/System32/config/SYSTEM"]


# ---------------------------------------------------------------------------
# Comparison without case
# ---------------------------------------------------------------------------

class TestCase:
    @pytest.mark.parametrize("path", [
        "/WINDOWS/system32/CONFIG/system",
        "/windows/system32/config/system",
        "/Windows/System32/Config/System",
    ])
    def test_path_in_another_case(self, listed, find, path):
        listed(path)

        assert find([SYSTEM]) == [(SYSTEM, 1, path)]

    def test_pattern_in_another_case(self, listed, find):
        listed("/Windows/System32/config/SYSTEM")
        pattern = "wINDOWS/SYSTEM32/CONFIG/system"

        assert find([pattern]) == [(pattern, 1, "/Windows/System32/config/SYSTEM")]

    def test_wildcard_pattern_and_file_name_in_another_case(self, listed, find):
        listed("/USERS/Bob/ntuser.dat", "/users/carol/NtUser.Dat")

        assert paths_of(find([NTUSER])) == ["/USERS/Bob/ntuser.dat", "/users/carol/NtUser.Dat"]

    def test_file_name_with_a_wildcard_in_another_case(self, listed, find):
        listed("/VAR/DB/Receipts/COM.APPLE.PKG.CORE.PLIST", "/var/db/receipts/com.apple.pkg.core.Plist")

        assert sorted(paths_of(find(["var/db/receipts/*.plist"]))) == [
            "/VAR/DB/Receipts/COM.APPLE.PKG.CORE.PLIST",
            "/var/db/receipts/com.apple.pkg.core.Plist",
        ]

    def test_user_folder_that_is_not_ascii(self, listed, find):
        listed("/Users/JÖRG Müller/NTUSER.DAT", "/Users/Зоя/ntuser.dat")

        assert sorted(paths_of(find([NTUSER]))) == ["/Users/JÖRG Müller/NTUSER.DAT", "/Users/Зоя/ntuser.dat"]

    def test_the_path_is_returned_as_the_file_list_has_it(self, listed, find):
        listed("/WINDOWS/System32/config/system")

        [(_pattern, _partition, path)] = find([SYSTEM])

        assert path == "/WINDOWS/System32/config/system"


# ---------------------------------------------------------------------------
# * and ? stay inside one segment
# ---------------------------------------------------------------------------

class TestWildcards:
    def test_star_does_not_cross_a_separator(self, listed, find):
        listed(
            "/Users/a/NTUSER.DAT",
            "/Users/a/b/NTUSER.DAT",
            "/Users/a/Desktop/old/NTUSER.DAT",
            "/Users/NTUSER.DAT",
        )

        assert paths_of(find([NTUSER])) == ["/Users/a/NTUSER.DAT"]

    def test_star_in_a_file_name(self, listed, find):
        listed(
            "/var/db/receipts/com.apple.pkg.Core.plist",
            "/var/db/receipts/sub/com.apple.pkg.Core.plist",
            "/var/db/receipts/com.apple.pkg.Core.bom",
            "/private/var/db/receipts/com.apple.pkg.Other.plist",
        )

        assert paths_of(find(["var/db/receipts/*.plist"])) == [
            "/var/db/receipts/com.apple.pkg.Core.plist"
        ]

    def test_star_in_the_middle_of_a_segment(self, listed, find):
        listed(
            "/Data/report-2026.txt",
            "/Data/report-.txt",
            "/Data/report/2026.txt",
            "/Data/summary-2026.txt",
        )

        assert paths_of(find(["Data/report-*.txt"])) == [
            "/Data/report-.txt", "/Data/report-2026.txt",
        ]

    def test_two_stars_are_two_segments(self, listed, find):
        listed(
            "/Users/a/AppData/Roaming/Microsoft/Protect/S-1-5-21-1/key",
            "/Users/a/AppData/Roaming/Microsoft/Protect/key",
            "/Users/a/AppData/Roaming/Microsoft/Protect/S-1-5-21-1/sub/key",
        )

        assert paths_of(find([DPAPI_PROTECT_PATTERN])) == [
            "/Users/a/AppData/Roaming/Microsoft/Protect/S-1-5-21-1/key"
        ]

    def test_question_mark_is_one_character_of_a_folder_name(self, listed, find):
        listed(
            "/Users/a/NTUSER.DAT",
            "/Users/ab/NTUSER.DAT",
            "/Users/a/b/NTUSER.DAT",
        )

        assert paths_of(find(["Users/?/NTUSER.DAT"])) == ["/Users/a/NTUSER.DAT"]

    def test_question_mark_is_one_character_of_a_file_name(self, listed, find):
        listed("/Data/file1.dat", "/Data/file.dat", "/Data/file12.dat", "/Data/x/file1.dat")

        assert paths_of(find(["Data/file?.dat"])) == ["/Data/file1.dat"]

    def test_question_mark_does_not_match_a_separator(self, listed, find):
        listed("/Data/a/b.txt", "/Data/a-b.txt")

        # "Data/a?b.txt" has two segments; "/Data/a/b.txt" has three
        assert paths_of(find(["Data/a?b.txt"])) == ["/Data/a-b.txt"]

    def test_bracket_in_a_listed_folder_is_matched_by_a_star(self, listed, find):
        listed("/Users/a[1]/NTUSER.DAT", "/Users/[x]/NTUSER.DAT", "/Users/]/NTUSER.DAT")

        assert paths_of(find([NTUSER])) == [
            "/Users/[x]/NTUSER.DAT", "/Users/]/NTUSER.DAT", "/Users/a[1]/NTUSER.DAT",
        ]

    def test_bracket_in_a_listed_file_name_is_matched_by_a_star(self, listed, find):
        listed("/var/db/receipts/pkg[1].plist", "/var/db/receipts/[.plist", "/var/db/receipts/pkg[1].bom")

        assert paths_of(find(["var/db/receipts/*.plist"])) == [
            "/var/db/receipts/[.plist", "/var/db/receipts/pkg[1].plist",
        ]

    def test_bracket_in_a_listed_path_is_matched_by_a_question_mark(self, listed, find):
        listed("/Users/[/NTUSER.DAT", "/Users/ab/NTUSER.DAT", "/Data/file[.dat", "/Data/file[1].dat")

        assert paths_of(find(["Users/?/NTUSER.DAT"])) == ["/Users/[/NTUSER.DAT"]
        assert paths_of(find(["Data/file?.dat"])) == ["/Data/file[.dat"]

    def test_bracket_in_a_listed_folder_next_to_a_fixed_file_name(self, listed, find):
        """The folder of a user holds the bracket; the rest of the pattern is fixed text."""
        listed("/Users/a[1]/AppData/Local/Microsoft/Windows/UsrClass.dat")

        assert paths_of(find(["Users/*/AppData/Local/Microsoft/Windows/UsrClass.dat"])) == [
            "/Users/a[1]/AppData/Local/Microsoft/Windows/UsrClass.dat"
        ]

    def test_closing_bracket_in_a_pattern_is_an_ordinary_character(self, listed, find):
        listed("/Data/file].dat", "/Data/file1.dat")

        assert paths_of(find(["Data/file].dat"])) == ["/Data/file].dat"]

    def test_underscore_in_a_pattern_is_not_a_wildcard(self, listed, find):
        # "_" is the one-character wildcard of SQL LIKE
        listed("/my_dir/a/x.txt", "/myXdir/a/x.txt", "/my_dir/a/my_x.txt", "/my_dir/a/myXx.txt")

        assert paths_of(find(["my_dir/*/x.txt"])) == ["/my_dir/a/x.txt"]
        assert paths_of(find(["my_dir/*/my_*.txt"])) == ["/my_dir/a/my_x.txt"]

    def test_percent_in_a_pattern_is_not_a_wildcard(self, listed, find):
        listed("/100%/a/x.txt", "/100abc/a/x.txt")

        assert paths_of(find(["100%/*/x.txt"])) == ["/100%/a/x.txt"]


# ---------------------------------------------------------------------------
# How the file list writes paths
# ---------------------------------------------------------------------------

class TestListedPaths:
    def test_paths_with_and_without_a_leading_slash(self, listed, find):
        listed("/Users/alice/NTUSER.DAT", "Users/bob/NTUSER.DAT")

        assert sorted(paths_of(find([NTUSER]))) == ["/Users/alice/NTUSER.DAT", "Users/bob/NTUSER.DAT"]

    def test_machine_hive_without_a_leading_slash(self, listed, find):
        listed("Windows/System32/config/SYSTEM", "Windows.old/Windows/System32/config/SYSTEM")

        assert paths_of(find([SYSTEM])) == ["Windows/System32/config/SYSTEM"]

    def test_match_has_partition_inode_and_name(self, evidence_db, evidence_id):
        add_to_file_list(evidence_db, evidence_id, "/Users/alice/NTUSER.DAT", 3, inode="4711-128-3")

        [(pattern, match)] = discover_root_globs(evidence_db, evidence_id, [NTUSER])

        assert pattern == NTUSER
        assert match.file_path == "/Users/alice/NTUSER.DAT"
        assert match.file_name == "NTUSER.DAT"
        assert match.partition_index == 3
        assert match.inode == 4711

    def test_rows_of_another_evidence_are_not_returned(self, evidence_db, evidence_id, find):
        add_to_file_list(evidence_db, evidence_id + 1, "/Users/alice/NTUSER.DAT", 1)

        assert find([NTUSER]) == []

    def test_empty_file_list_gives_no_match(self, find):
        assert find([SYSTEM, NTUSER]) == []


# ---------------------------------------------------------------------------
# One row once, with the first pattern that matches
# ---------------------------------------------------------------------------

class TestFirstPattern:
    PATTERNS = ["Users/*/NTUSER.DAT", "Users/alice/*", "*/alice/NTUSER.DAT"]

    def test_row_matching_three_patterns_is_returned_once(self, listed, find):
        listed("/Users/alice/NTUSER.DAT")

        assert find(self.PATTERNS) == [("Users/*/NTUSER.DAT", 1, "/Users/alice/NTUSER.DAT")]

    def test_the_first_pattern_in_the_list_is_reported(self, listed, find):
        listed("/Users/alice/NTUSER.DAT")

        assert find(list(reversed(self.PATTERNS))) == [
            ("*/alice/NTUSER.DAT", 1, "/Users/alice/NTUSER.DAT")
        ]

    def test_the_same_pattern_twice(self, listed, find):
        listed("/Users/alice/NTUSER.DAT")

        assert find([NTUSER, NTUSER]) == [(NTUSER, 1, "/Users/alice/NTUSER.DAT")]

    def test_each_row_gets_its_own_pattern(self, listed, find):
        listed("/Users/alice/NTUSER.DAT", "/Windows/System32/config/SYSTEM", "/Users/alice/other.txt")

        assert find([SYSTEM, NTUSER]) == [
            (NTUSER, 1, "/Users/alice/NTUSER.DAT"),
            (SYSTEM, 1, "/Windows/System32/config/SYSTEM"),
        ]

    def test_file_name_of_one_pattern_at_the_path_of_another(self, listed, find):
        # The SQL search combines every file name with every path
        listed("/Windows/System32/config/NTUSER.DAT", "/Users/alice/SYSTEM")

        assert find([SYSTEM, NTUSER]) == []


# ---------------------------------------------------------------------------
# Every partition, ordered by partition and path
# ---------------------------------------------------------------------------

class TestPartitions:
    def test_same_path_on_two_partitions_gives_two_matches(self, evidence_db, evidence_id):
        add_to_file_list(evidence_db, evidence_id, "/Windows/System32/config/SYSTEM", 2, inode="22")
        add_to_file_list(evidence_db, evidence_id, "/Windows/System32/config/SYSTEM", 1, inode="11")

        found = discover_root_globs(evidence_db, evidence_id, [SYSTEM])

        assert [(m.partition_index, m.file_path, m.inode) for _pattern, m in found] == [
            (1, "/Windows/System32/config/SYSTEM", 11),
            (2, "/Windows/System32/config/SYSTEM", 22),
        ]

    def test_order_is_partition_then_path(self, listed, find):
        listed("/Users/zoe/NTUSER.DAT", "/Users/adam/NTUSER.DAT", partition=3)
        listed("/Windows/System32/config/SYSTEM", "/Users/mia/NTUSER.DAT", partition=1)
        listed("/Users/bob/NTUSER.DAT", partition=2)

        result = find([NTUSER, SYSTEM])

        assert [(partition, path) for _pattern, partition, path in result] == [
            (1, "/Users/mia/NTUSER.DAT"),
            (1, "/Windows/System32/config/SYSTEM"),
            (2, "/Users/bob/NTUSER.DAT"),
            (3, "/Users/adam/NTUSER.DAT"),
            (3, "/Users/zoe/NTUSER.DAT"),
        ]

    def test_order_does_not_depend_on_the_order_of_the_patterns(self, listed, find):
        listed("/Users/mia/NTUSER.DAT", "/Windows/System32/config/SYSTEM", partition=2)
        listed("/Users/mia/NTUSER.DAT", partition=1)

        first = [(partition, path) for _pattern, partition, path in find([NTUSER, SYSTEM])]
        second = [(partition, path) for _pattern, partition, path in find([SYSTEM, NTUSER])]

        assert first == second == [
            (1, "/Users/mia/NTUSER.DAT"),
            (2, "/Users/mia/NTUSER.DAT"),
            (2, "/Windows/System32/config/SYSTEM"),
        ]


# ---------------------------------------------------------------------------
# Deleted rows
# ---------------------------------------------------------------------------

class TestDeleted:
    @pytest.fixture
    def with_deleted(self, evidence_db, listed):
        listed("/Users/alice/NTUSER.DAT", "/Users/gone/NTUSER.DAT")
        evidence_db.execute(
            "UPDATE file_list SET deleted = 1 WHERE file_path = '/Users/gone/NTUSER.DAT'"
        )
        evidence_db.commit()

    def test_deleted_rows_are_left_out_by_default(self, with_deleted, find):
        assert paths_of(find([NTUSER])) == ["/Users/alice/NTUSER.DAT"]

    def test_deleted_rows_on_request(self, with_deleted, evidence_db, evidence_id):
        found = discover_root_globs(evidence_db, evidence_id, [NTUSER], exclude_deleted=False)

        assert [(m.file_path, m.deleted) for _pattern, m in found] == [
            ("/Users/alice/NTUSER.DAT", False),
            ("/Users/gone/NTUSER.DAT", True),
        ]


# ---------------------------------------------------------------------------
# Patterns that are rejected, database errors
# ---------------------------------------------------------------------------

class TestErrors:
    @pytest.mark.parametrize("pattern", ["", "/", "//", "Users//NTUSER.DAT", "Users/*//x"])
    def test_empty_pattern_or_segment_is_rejected(self, evidence_db, evidence_id, pattern):
        with pytest.raises(ValueError, match="empty segment"):
            discover_root_globs(evidence_db, evidence_id, [SYSTEM, pattern])

    @pytest.mark.parametrize("pattern", [
        "Data/file[12].dat",
        "Data/file[1].dat",
        "Users/[ab]/NTUSER.DAT",
        "[Ww]indows/System32/config/SYSTEM",
        "Users/*/file[.dat",
        "Data/[*].plist",
        "Data/[!a]?.dat",
    ])
    def test_pattern_with_a_bracket_is_rejected(self, evidence_db, evidence_id, listed, pattern):
        """Character classes are not supported: the file list query would read the
        bracket as a character, the comparison after it as a class."""
        listed("/Data/file1.dat", "/Data/file[1].dat", "/Users/a/NTUSER.DAT")

        with pytest.raises(ValueError, match="character classes are not supported"):
            discover_root_globs(evidence_db, evidence_id, [NTUSER, pattern])

    def test_patterns_before_issue_93_are_rejected(self, evidence_db, evidence_id):
        """The patterns for ``evidence_fs.iter_paths`` wrote the case as classes."""
        with pytest.raises(ValueError, match=r"\["):
            discover_root_globs(evidence_db, evidence_id, ["[Uu][Ss][Ee][Rr][Ss]/*/NTUSER.DAT"])

    @pytest.mark.parametrize("pattern", [
        "**/NTUSER.DAT",
        "**/Windows/System32/config/SYSTEM",
        "Users/**/NTUSER.DAT",
        "Users/*/AppData/**/UsrClass.dat",
        "Users/alice/**",
        "Users/*/Library/Preferences/**",
        "Users/a**/NTUSER.DAT",
        "Users/**b/NTUSER.DAT",
        "Data/**.plist",
        "**",
    ], ids=[
        "start", "start-machine-hive", "middle", "middle-after-star", "end", "end-after-star",
        "inside-a-segment-end", "inside-a-segment-start", "in-the-file-name", "alone",
    ])
    def test_pattern_with_a_recursive_wildcard_is_rejected(self, evidence_db, evidence_id, listed, pattern):
        """``**`` would match across folders: a pattern would no longer start at the root."""
        listed(
            "/Users/alice/NTUSER.DAT", "/Windows.old/Users/alice/NTUSER.DAT",
            "/Windows/System32/config/SYSTEM", "/Data/a.plist",
        )

        with pytest.raises(ValueError, match="recursive wildcards are not supported"):
            discover_root_globs(evidence_db, evidence_id, [NTUSER, pattern])

    def test_rejected_recursive_wildcard_names_the_pattern(self, evidence_db, evidence_id):
        with pytest.raises(ValueError) as error:
            discover_root_globs(evidence_db, evidence_id, [SYSTEM, "Users/**/NTUSER.DAT"])

        assert "'Users/**/NTUSER.DAT'" in str(error.value)

    def test_single_stars_in_two_segments_are_not_a_recursive_wildcard(self, listed, find):
        listed("/Users/a/x/NTUSER.DAT", "/Users/a/x/y/NTUSER.DAT")

        assert paths_of(find(["Users/*/*/NTUSER.DAT"])) == ["/Users/a/x/NTUSER.DAT"]

    @pytest.mark.parametrize("pattern", [
        "", "Users//NTUSER.DAT", "Data/file[12].dat", "Users/*/NTUSER%",
        "**/NTUSER.DAT", "Users/**/NTUSER.DAT", "Users/alice/**",
    ])
    def test_rejected_pattern_runs_no_query(self, evidence_db, evidence_id, pattern):
        conn = FileListFailure(evidence_db)

        with pytest.raises(ValueError):
            discover_root_globs(conn, evidence_id, [SYSTEM, pattern])

        assert conn.file_list_queries == []

    def test_no_pattern_of_the_three_extractors_has_a_bracket(self):
        for pattern in [*STANDARD_HIVE_PATTERNS, *DPAPI_PATTERNS, *PLIST_PATTERNS]:
            assert "[" not in pattern, pattern

    def test_no_pattern_of_the_three_extractors_has_a_recursive_wildcard(self):
        for pattern in [*STANDARD_HIVE_PATTERNS, *DPAPI_PATTERNS, *PLIST_PATTERNS]:
            assert "**" not in pattern, pattern

    def test_sql_like_pattern_as_file_name_is_rejected(self, evidence_db, evidence_id):
        with pytest.raises(ValueError, match="SQL LIKE pattern"):
            discover_root_globs(evidence_db, evidence_id, ["Users/*/NTUSER%"])

    def test_no_patterns_give_no_match_and_no_query(self, evidence_db, evidence_id, listed):
        listed("/Users/alice/NTUSER.DAT")
        conn = FileListFailure(evidence_db)

        assert discover_root_globs(conn, evidence_id, []) == []
        assert conn.file_list_queries == []

    def test_database_error_raises(self, evidence_db, evidence_id, listed):
        listed("/Users/alice/NTUSER.DAT")
        conn = FileListFailure(evidence_db, fail=lambda sql: True, error="database is locked")

        with pytest.raises(FileListQueryError, match="database is locked"):
            discover_root_globs(conn, evidence_id, [NTUSER])

    def test_missing_table_raises(self, evidence_db, evidence_id):
        evidence_db.execute("DROP TABLE file_list")
        evidence_db.commit()

        with pytest.raises(FileListQueryError, match="no such table"):
            discover_root_globs(evidence_db, evidence_id, [NTUSER])


# ---------------------------------------------------------------------------
# One query, whatever the number of patterns
# ---------------------------------------------------------------------------

DPAPI_PATTERNS = [
    *HIVE_PATTERNS.values(),
    DPAPI_PROTECT_PATTERN,
    *(pattern for _browser, pattern in chromium_local_state_patterns()),
]
PLIST_PATTERNS = [pattern for pattern, _parser in PLIST_SEARCH_PATTERNS]


class TestNumberOfQueries:
    @pytest.mark.parametrize("patterns", [
        [SYSTEM],
        [SYSTEM, NTUSER],
        STANDARD_HIVE_PATTERNS,
        DPAPI_PATTERNS,
        PLIST_PATTERNS,
        [f"Folder{number}/*/file{number}.dat" for number in range(200)],
    ], ids=["one", "two", "registry", "dpapi", "plist", "two-hundred"])
    def test_one_query_for_all_patterns(self, evidence_db, evidence_id, listed, patterns):
        listed("/Windows/System32/config/SYSTEM", "/Users/alice/NTUSER.DAT")
        conn = FileListFailure(evidence_db)

        discover_root_globs(conn, evidence_id, patterns)

        assert len(conn.file_list_queries) == 1

    def test_all_patterns_are_searched_in_the_one_query(self, evidence_db, evidence_id, listed):
        patterns = [f"Folder{number}/*/file{number}.dat" for number in range(200)]
        listed("/Folder0/a/file0.dat", "/Folder199/b/file199.dat", "/Folder1/a/file2.dat")

        found = discover_root_globs(evidence_db, evidence_id, patterns)

        assert [(pattern, match.file_path) for pattern, match in found] == [
            ("Folder0/*/file0.dat", "/Folder0/a/file0.dat"),
            ("Folder199/*/file199.dat", "/Folder199/b/file199.dat"),
        ]


# ---------------------------------------------------------------------------
# The patterns of the three extractors
# ---------------------------------------------------------------------------

class TestExtractorPatterns:
    def test_registry_patterns(self, listed, find):
        wanted = [
            "/Windows/System32/config/SYSTEM",
            "/Windows/System32/config/SOFTWARE",
            "/Windows/System32/config/SAM",
            "/Windows/System32/config/SECURITY",
            "/Users/alice/NTUSER.DAT",
            "/Users/alice/AppData/Local/Microsoft/Windows/UsrClass.dat",
            "/Documents and Settings/bob/NTUSER.DAT",
            "/Documents and Settings/bob/Local Settings/Application Data/Microsoft/Windows/UsrClass.dat",
        ]
        other = [
            "/Windows/System32/config/DEFAULT",
            "/Windows/System32/config/SYSTEM.LOG1",
            "/Windows/System32/config/RegBack/SAM",
            "/Windows.old/Windows/System32/config/SOFTWARE",
            "/Windows.old/Users/alice/NTUSER.DAT",
            "/Users/alice/NTUSER.DAT.LOG1",
            "/Users/alice/Desktop/NTUSER.DAT",
            "/Windows/ServiceProfiles/LocalService/NTUSER.DAT",
        ]
        listed(*wanted, *other)

        assert sorted(paths_of(find(STANDARD_HIVE_PATTERNS))) == sorted(wanted)

    def test_winnt_hives(self, listed, find):
        wanted = [f"/WINNT/system32/config/{name}" for name in ("SAM", "SECURITY", "SOFTWARE", "SYSTEM")]
        listed(*wanted, "/WINNT/system32/config/default", "/WINNT/repair/SYSTEM")

        assert paths_of(find(STANDARD_HIVE_PATTERNS)) == wanted

    def test_dpapi_patterns(self, listed, find):
        sid = "S-1-5-21-1111111111-2222222222-3333333333-1001"
        protect = f"/Users/alice/AppData/Roaming/Microsoft/Protect/{sid}"
        wanted = [
            "/Windows/System32/config/SYSTEM",
            "/Windows/System32/config/SAM",
            "/Windows/System32/config/SECURITY",
            f"{protect}/01234567-89ab-cdef-0123-456789abcdef",
            f"{protect}/Preferred",
            "/Users/alice/AppData/Local/Google/Chrome/User Data/Local State",
            "/Users/alice/AppData/Local/Microsoft/Edge/User Data/Local State",
            "/Users/alice/AppData/Local/BraveSoftware/Brave-Browser/User Data/Local State",
            "/Users/alice/AppData/Roaming/Opera Software/Opera Stable/Local State",
            "/Users/alice/AppData/Local/Vivaldi/User Data/Local State",
        ]
        other = [
            "/Windows/System32/config/SOFTWARE",
            "/Users/alice/AppData/Roaming/Microsoft/Protect/CREDHIST",
            "/Users/alice/AppData/Local/Google/Chrome/User Data/Default/Local State",
            "/Windows.old/Users/alice/AppData/Local/Google/Chrome/User Data/Local State",
            f"/Windows.old{protect}/01234567-89ab-cdef-0123-456789abcdef",
        ]
        listed(*wanted, *other)

        assert sorted(paths_of(find(DPAPI_PATTERNS))) == sorted(wanted)

    def test_plist_patterns(self, listed, find):
        wanted = [
            "/System/Library/CoreServices/SystemVersion.plist",
            "/Library/Preferences/.GlobalPreferences.plist",
            "/Applications/Safari.app/Contents/Info.plist",
            "/var/db/receipts/com.apple.pkg.Core.plist",
            "/Users/a/Library/Preferences/com.apple.finder.plist",
            "/Users/a/Library/Preferences/com.apple.LaunchServices.QuarantineEventsV2",
            "/Users/a/Library/Preferences/com.apple.LaunchServices/com.apple.launchservices.secure.plist",
        ]
        other = [
            "/Volumes/Backup/System/Library/CoreServices/SystemVersion.plist",
            "/Applications/Utilities/Terminal.app/Contents/Info.plist",
            "/Applications/Safari.app/Contents/Resources/Info.plist",
            "/Users/a/Library/Preferences/ByHost/com.apple.finder.plist",
            "/Users/a/Library/Preferences/com.apple.dock.plist",
        ]
        listed(*wanted, *other)

        assert sorted(paths_of(find(PLIST_PATTERNS))) == sorted(wanted)
