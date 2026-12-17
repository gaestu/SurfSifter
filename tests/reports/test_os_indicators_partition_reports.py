"""Partitions in the report modules that read os_indicators (issue #93).

Registry Reader and macOS Plist Reader read every partition of an image, so
os_indicators can hold the rows of two installations. The reports keep them
apart:

- System Summary: one block per partition, with a heading that names it
- Installed Applications, Application Execution: a "Partition" column

and only when the rows they show come from more than one partition. With rows
of one partition the output is the same as without the partition.
"""

from __future__ import annotations

import json
import re
import sqlite3
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import pytest

from reports.locales import TRANSLATIONS, get_translations
from reports.modules.application_execution.module import ApplicationExecutionModule
from reports.modules.installed_applications.module import InstalledApplicationsModule
from reports.modules.system_summary.module import SystemSummaryModule
from reports.partitions import (
    count_partitions,
    has_partition_column,
    partition_cell,
    partition_heading,
    partition_sort_key,
    split_by_partition,
)

# (partition_index, type, name, value, path, hive, extra)
Row = Tuple[Optional[int], str, str, Optional[str], str, str, Optional[Dict[str, Any]]]

ALL_SECTIONS = [
    "system_info",
    "users",
    "installed_software",
    "autostart",
    "network",
    "browser_detection",
    "user_activity",
    "execution_history",
]

PARTITION_TITLE = '<h3 class="partition-title">'


def make_db(rows: Iterable[Row], partition_column: bool = True) -> sqlite3.Connection:
    """Evidence database with os_indicators and the tag tables.

    partition_column=False gives the table as it was before migration 0011;
    the partition of the rows is then dropped.
    """
    conn = sqlite3.connect(":memory:")
    conn.row_factory = sqlite3.Row
    column = ", partition_index INTEGER" if partition_column else ""
    conn.executescript(
        f"""
        CREATE TABLE os_indicators (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            evidence_id INTEGER NOT NULL,
            type TEXT NOT NULL,
            name TEXT NOT NULL,
            value TEXT,
            path TEXT,
            hive TEXT,
            confidence TEXT,
            detected_at_utc TEXT,
            provenance TEXT,
            extra_json TEXT{column}
        );
        CREATE TABLE tags (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE tag_associations (
            id INTEGER PRIMARY KEY,
            tag_id INTEGER NOT NULL,
            evidence_id INTEGER NOT NULL,
            artifact_type TEXT NOT NULL,
            artifact_id INTEGER NOT NULL
        );
        """
    )
    for partition, ind_type, name, value, path, hive, extra in rows:
        values: List[Any] = [
            1, ind_type, name, value, path, hive,
            json.dumps(extra) if extra is not None else None,
        ]
        if partition_column:
            conn.execute(
                """INSERT INTO os_indicators
                   (evidence_id, type, name, value, path, hive, extra_json, partition_index)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                values + [partition],
            )
        else:
            conn.execute(
                """INSERT INTO os_indicators
                   (evidence_id, type, name, value, path, hive, extra_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                values,
            )
    conn.commit()
    return conn


def tag_rows(conn: sqlite3.Connection, tag: str, artifact_type: str, values: Sequence[str]) -> None:
    """Tag the os_indicators rows with the given values."""
    tag_id = conn.execute("INSERT INTO tags (name) VALUES (?)", (tag,)).lastrowid
    for value in values:
        for (row_id,) in conn.execute(
            "SELECT id FROM os_indicators WHERE value = ? ORDER BY id", (value,)
        ).fetchall():
            conn.execute(
                """INSERT INTO tag_associations (tag_id, evidence_id, artifact_type, artifact_id)
                   VALUES (?, 1, ?, ?)""",
                (tag_id, artifact_type, row_id),
            )
    conn.commit()


def on_partition(rows: Iterable[Row], partition: Optional[int]) -> List[Row]:
    """The same rows on another partition."""
    return [(partition,) + tuple(row[1:]) for row in rows]  # type: ignore[misc]


# =============================================================================
# Shared helpers (reports.partitions)
# =============================================================================


class TestPartitionHelpers:
    """Order and labels shared by the three modules."""

    def test_order_is_number_ascending_then_not_recorded(self):
        values = [None, 10, 2, None, 0, 3]
        assert sorted(values, key=partition_sort_key) == [0, 2, 3, 10, None, None]

    def test_count_partitions_counts_null_as_one_group(self):
        assert count_partitions([]) == 0
        assert count_partitions([2, 2, 2]) == 1
        assert count_partitions([None, None]) == 1
        assert count_partitions([2, None, 2]) == 2
        assert count_partitions([1, 2, None]) == 3

    def test_split_keeps_row_order_inside_a_partition(self):
        rows = [
            {"partition_index": 3, "v": "a"},
            {"partition_index": None, "v": "b"},
            {"partition_index": 1, "v": "c"},
            {"partition_index": 3, "v": "d"},
            {"partition_index": None, "v": "e"},
        ]
        groups = split_by_partition(rows)
        assert [partition for partition, _ in groups] == [1, 3, None]
        assert [[r["v"] for r in group] for _, group in groups] == [["c"], ["a", "d"], ["b", "e"]]

    def test_split_of_rows_without_the_key_is_one_not_recorded_group(self):
        groups = split_by_partition([{"v": "a"}, {"v": "b"}])
        assert [partition for partition, _ in groups] == [None]

    def test_labels_english(self):
        t = get_translations("en")
        assert partition_heading(2, t) == "Partition 2"
        assert partition_heading(None, t) == "Partition not recorded"
        assert partition_cell(2, t) == "2"
        assert partition_cell(None, t) == "Not recorded"

    def test_labels_german(self):
        t = get_translations("de")
        assert partition_heading(2, t) == "Partition 2"
        assert partition_heading(None, t) == "Partition nicht erfasst"
        assert partition_cell(None, t) == "Nicht erfasst"

    def test_labels_without_translations_fall_back_to_english(self):
        assert partition_heading(0, {}) == "Partition 0"
        assert partition_heading(None, {}) == "Partition not recorded"
        assert partition_cell(None, {}) == "Not recorded"

    def test_labels_exist_in_every_locale(self):
        for locale, translations in TRANSLATIONS.items():
            for key in (
                "partition",
                "partition_number",
                "partition_not_recorded",
                "partition_value_not_recorded",
            ):
                assert translations.get(key), f"{locale} misses {key}"
            assert "{number}" in translations["partition_number"]

    def test_has_partition_column(self):
        assert has_partition_column(make_db([])) is True
        assert has_partition_column(make_db([], partition_column=False)) is False
        # No os_indicators table at all
        assert has_partition_column(sqlite3.connect(":memory:")) is False


# =============================================================================
# System Summary
# =============================================================================

# One Windows installation: something for every section
WINDOWS_NEW: List[Row] = [
    (1, "system:computer_name", "ComputerName", "PC-NEW", "ControlSet001\\Control\\ComputerName", "SYSTEM", None),
    (1, "system:os_version", "ProductName", "Windows 11 Pro", "Microsoft\\Windows NT\\CurrentVersion", "SOFTWARE", None),
    (1, "system:user_profile", "ProfileImagePath", "John", "ProfileList\\S-1-5-21-new", "SOFTWARE",
     {"profile_path": "C:\\Users\\John"}),
    (1, "system:local_user", "Names", "John", "SAM\\Names\\John", "SAM", None),
    (1, "system:installed_software", "DisplayName", "Google Chrome", "Uninstall\\Chrome", "SOFTWARE",
     {"version": "120.0"}),
    (1, "system:installed_software", "DisplayName", "NewOnlyTool", "Uninstall\\NewOnlyTool", "SOFTWARE", None),
    (1, "startup:run_key", "Updater", "C:\\updater.exe", "Run", "SOFTWARE", None),
    (1, "network:dhcp_ip", "network:dhcp_ip", "192.168.1.10", "Interfaces\\{A}\\DhcpIPAddress", "SYSTEM", None),
    (1, "network:profile_name", "network:profile_name", "NewNet", "Profiles\\{G}\\ProfileName", "SOFTWARE", None),
    (1, "browser:registered_browser", "browser:registered_browser", "Firefox-NEW", "StartMenuInternet\\Firefox", "SOFTWARE", None),
    (1, "typed_paths", "url1", "C:\\NewTyped", "TypedPaths", "NTUSER", None),
    (1, "execution:user_assist", "new.exe", "C:\\new.exe", "UserAssist\\{G}\\Count", "NTUSER",
     {"run_count": 7}),
]

# A second, older installation that shares names with the first one
WINDOWS_OLD: List[Row] = [
    (3, "system:computer_name", "ComputerName", "PC-OLD", "ControlSet001\\Control\\ComputerName", "SYSTEM", None),
    (3, "system:os_version", "ProductName", "Windows 7 Home", "Microsoft\\Windows NT\\CurrentVersion", "SOFTWARE", None),
    (3, "system:user_profile", "ProfileImagePath", "John", "ProfileList\\S-1-5-21-old", "SOFTWARE",
     {"profile_path": "C:\\Users\\John.OLD"}),
    (3, "system:installed_software", "DisplayName", "Google Chrome", "Uninstall\\Chrome", "SOFTWARE",
     {"version": "49.0"}),
    (3, "system:installed_software", "DisplayName", "OldOnlyTool", "Uninstall\\OldOnlyTool", "SOFTWARE", None),
    (3, "startup:run_key", "Updater", "C:\\updater.exe", "NTUSER\\Run", "NTUSER", None),
    (3, "network:dhcp_ip", "network:dhcp_ip", "192.168.1.10", "Interfaces\\{A}\\DhcpIPAddress", "SYSTEM", None),
    (3, "network:profile_last_connected", "network:profile_last_connected", "2015-03-01 08:00:00",
     "Profiles\\{G}\\DateLastConnected", "SOFTWARE", None),
    (3, "browser:registered_browser", "browser:registered_browser", "IEXPLORE-OLD", "StartMenuInternet\\IE", "SOFTWARE", None),
    (3, "typed_paths", "url1", "C:\\OldTyped", "TypedPaths", "NTUSER", None),
    (3, "execution:user_assist", "old.exe", "C:\\old.exe", "UserAssist\\{G}\\Count", "NTUSER",
     {"run_count": 99}),
]


def summary_blocks(html: str) -> List[Tuple[str, str]]:
    """Split a System Summary into (heading, block html), in page order."""
    parts = html.split(PARTITION_TITLE)[1:]
    blocks = []
    for part in parts:
        heading, _, rest = part.partition("</h3>")
        blocks.append((heading, rest))
    return blocks


@pytest.fixture
def summary() -> SystemSummaryModule:
    return SystemSummaryModule()


class TestSystemSummaryPartitions:
    """One block per partition, only with more than one partition."""

    def test_two_partitions_give_two_blocks_in_partition_order(self, summary):
        # The older installation is inserted first: the order must not follow row ids
        conn = make_db(WINDOWS_OLD + WINDOWS_NEW)

        html = summary.render(conn, 1, {"sections": ALL_SECTIONS})

        blocks = summary_blocks(html)
        assert [heading for heading, _ in blocks] == ["Partition 1", "Partition 3"]

        new_block, old_block = blocks[0][1], blocks[1][1]
        for text in ("PC-NEW", "Windows 11 Pro", "NewOnlyTool", "NewNet", "Firefox-NEW",
                     "C:\\NewTyped", "C:\\new.exe"):
            assert text in new_block
            assert text not in old_block
        for text in ("PC-OLD", "Windows 7 Home", "OldOnlyTool", "IEXPLORE-OLD",
                     "C:\\OldTyped", "C:\\old.exe"):
            assert text in old_block
            assert text not in new_block

    def test_every_block_has_every_selected_section(self, summary):
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        html = summary.render(conn, 1, {"sections": ALL_SECTIONS})

        for _, block in summary_blocks(html):
            for title in ("System Information", "User Accounts", "Installed Software",
                          "Autostart Entries", "Network Configuration", "Browser Detection",
                          "User Activity", "Execution History"):
                assert block.count(f'<h4 class="section-title">{title}') == 1

    def test_same_system_info_type_is_shown_in_both_blocks(self, summary):
        """First row per type must not win across partitions."""
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        html = summary.render(conn, 1, {"sections": ["system_info"]})

        blocks = summary_blocks(html)
        assert len(blocks) == 2
        assert "PC-NEW" in blocks[0][1] and "Windows 11 Pro" in blocks[0][1]
        assert "PC-OLD" in blocks[1][1] and "Windows 7 Home" in blocks[1][1]
        assert html.count("Computer Name") == 2

    def test_same_username_is_shown_in_both_blocks(self, summary):
        """Users are deduplicated by name inside a partition only."""
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        html = summary.render(conn, 1, {"sections": ["users"]})

        blocks = summary_blocks(html)
        assert len(blocks) == 2
        assert "C:\\Users\\John</td>" in blocks[0][1]
        assert "C:\\Users\\John.OLD</td>" in blocks[1][1]
        assert html.count('<td class="user-name">John</td>') == 2
        # John is a SAM account on partition 1 only
        assert "Local Account" in blocks[0][1] and "Profile Only" not in blocks[0][1]
        assert "Profile Only" in blocks[1][1] and "Local Account" not in blocks[1][1]

    def test_same_software_name_is_shown_in_both_blocks(self, summary):
        """Software is deduplicated by name inside a partition only."""
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        html = summary.render(conn, 1, {"sections": ["installed_software"]})

        blocks = summary_blocks(html)
        assert len(blocks) == 2
        assert "Google Chrome" in blocks[0][1] and "120.0" in blocks[0][1]
        assert "Google Chrome" in blocks[1][1] and "49.0" in blocks[1][1]
        assert "49.0" not in blocks[0][1] and "120.0" not in blocks[1][1]
        # Two entries each: the count is per installation
        assert "Installed Software" in blocks[0][1] and "(2)" in blocks[0][1]
        assert "(2)" in blocks[1][1]

    def test_same_autostart_entry_is_not_merged_across_partitions(self, summary):
        """HKLM on one partition and HKCU on the other are not one 'HKLM+HKCU' entry."""
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        html = summary.render(conn, 1, {"sections": ["autostart"]})

        blocks = summary_blocks(html)
        assert len(blocks) == 2
        assert "HKLM+HKCU" not in html
        assert "HKLM" in blocks[0][1] and "HKCU" not in blocks[0][1]
        assert "HKCU" in blocks[1][1] and "HKLM" not in blocks[1][1]

    def test_network_values_are_not_merged_across_partitions(self, summary):
        """Same DHCP address and same profile key on two partitions stay apart."""
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        html = summary.render(conn, 1, {"sections": ["network"]})

        blocks = summary_blocks(html)
        assert len(blocks) == 2
        assert "192.168.1.10" in blocks[0][1] and "192.168.1.10" in blocks[1][1]
        # The profile is named on partition 1; the date of the same key on
        # partition 3 must not be attached to it
        assert "NewNet" in blocks[0][1]
        assert "NewNet" not in blocks[1][1]
        assert "2015" not in blocks[0][1]

    def test_timezone_fallback_stays_inside_the_partition(self, summary):
        """A DLL reference is not replaced by the timezone key of another partition."""
        conn = make_db([
            (1, "system:computer_name", "ComputerName", "PC-NEW", "p", "SYSTEM", None),
            (1, "system:timezone_standard", "system:timezone_standard", "@tzres.dll,-322", "p", "SYSTEM", None),
            (2, "system:timezone_key", "system:timezone_key", "W. Europe Standard Time", "p", "SYSTEM", None),
        ])

        html = summary.render(conn, 1, {"sections": ["system_info"]})

        blocks = summary_blocks(html)
        assert [heading for heading, _ in blocks] == ["Partition 1", "Partition 2"]
        assert "W. Europe Standard Time" not in blocks[0][1]
        assert "tzres" not in blocks[0][1]
        assert "W. Europe Standard Time" in blocks[1][1]

    def test_not_recorded_rows_are_their_own_block_last(self, summary):
        """Rows from before the upgrade (NULL) next to numbered rows."""
        legacy_rows = on_partition(
            [r for r in WINDOWS_OLD if r[1].startswith("system:")], None
        )
        conn = make_db(legacy_rows + WINDOWS_NEW)

        html = summary.render(conn, 1, {"sections": ["system_info", "users", "installed_software"]})

        blocks = summary_blocks(html)
        assert [heading for heading, _ in blocks] == ["Partition 1", "Partition not recorded"]
        assert "PC-NEW" in blocks[0][1] and "PC-OLD" not in blocks[0][1]
        assert "PC-OLD" in blocks[1][1] and "PC-NEW" not in blocks[1][1]
        assert "John.OLD" in blocks[1][1] and "49.0" in blocks[1][1]

    def test_three_groups_are_ordered_by_number_then_not_recorded(self, summary):
        rows = (
            on_partition(WINDOWS_OLD[:1], None)
            + on_partition(WINDOWS_OLD[:1], 10)
            + on_partition(WINDOWS_NEW[:1], 2)
        )
        conn = make_db(rows)

        html = summary.render(conn, 1, {"sections": ["system_info"]})

        assert [heading for heading, _ in summary_blocks(html)] == [
            "Partition 2", "Partition 10", "Partition not recorded",
        ]

    def test_german_headings(self, summary):
        conn = make_db(on_partition(WINDOWS_OLD, None) + WINDOWS_NEW)
        config = {
            "sections": ["system_info"],
            "_locale": "de",
            "_translations": get_translations("de"),
        }

        html = summary.render(conn, 1, config)

        assert [heading for heading, _ in summary_blocks(html)] == [
            "Partition 1", "Partition nicht erfasst",
        ]

    def test_one_partition_has_no_heading_and_equals_output_without_partition(self, summary):
        """Rows of one partition: the same HTML as from a database without the column."""
        legacy = make_db(WINDOWS_NEW, partition_column=False)
        for config in (
            {},
            {"sections": ALL_SECTIONS},
            {"sections": ALL_SECTIONS, "show_paths": True, "show_system_profiles": True,
             "software_limit": "all"},
            {"sections": ALL_SECTIONS, "_locale": "de", "_translations": get_translations("de"),
             "_date_format": "us"},
        ):
            expected = summary.render(legacy, 1, dict(config))
            assert "partition-title" not in expected
            assert "Partition" not in expected

            for partition in (0, 1, 7, None):
                conn = make_db(on_partition(WINDOWS_NEW, partition))
                assert summary.render(conn, 1, dict(config)) == expected

    def test_partition_without_rows_in_selected_sections_gives_no_block(self, summary):
        """'More than one partition' is judged on the rows that are shown."""
        rows = WINDOWS_NEW + [
            (2, "execution:user_assist", "only.exe", "C:\\only.exe", "UserAssist", "NTUSER", {"run_count": 1}),
        ]
        conn = make_db(rows)

        # Partition 2 has nothing for the selected sections: no heading, and the
        # same output as with the rows of partition 1 alone
        html = summary.render(conn, 1, {"sections": ["system_info", "users", "network"]})
        assert "partition-title" not in html
        assert html == summary.render(
            make_db(WINDOWS_NEW), 1, {"sections": ["system_info", "users", "network"]}
        )

        # With the execution history selected it has: two blocks
        html = summary.render(conn, 1, {"sections": ["system_info", "execution_history"]})
        blocks = summary_blocks(html)
        assert [heading for heading, _ in blocks] == ["Partition 1", "Partition 2"]
        assert "C:\\only.exe" in blocks[1][1] and "C:\\only.exe" not in blocks[0][1]
        # A section without rows says so inside its block
        assert "No system information found" in blocks[1][1]
        assert "No system information found" not in blocks[0][1]

    def test_no_rows_at_all_gives_the_empty_messages_once(self, summary):
        conn = make_db([])

        html = summary.render(conn, 1, {"sections": ["system_info", "users"]})

        assert "partition-title" not in html
        assert html.count("No system information found") == 1
        assert html.count("No user accounts found") == 1
        assert html == summary.render(
            make_db([], partition_column=False), 1, {"sections": ["system_info", "users"]}
        )

    def test_rows_of_two_partitions_without_shown_rows_give_the_empty_messages_once(self, summary):
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        # Nothing of either partition belongs to a section that is not selected
        html = summary.render(conn, 2, {"sections": ["system_info"]})

        assert "partition-title" not in html
        assert html.count("No system information found") == 1

    def test_show_system_profiles_applies_to_every_block(self, summary):
        rows = [
            (1, "system:user_profile", "ProfileImagePath", "systemprofile", "ProfileList\\S-1-5-18", "SOFTWARE", None),
            (1, "system:user_profile", "ProfileImagePath", "Alice", "ProfileList\\a", "SOFTWARE", None),
            (2, "system:user_profile", "ProfileImagePath", "LocalService", "ProfileList\\S-1-5-19", "SOFTWARE", None),
            (2, "system:user_profile", "ProfileImagePath", "Bob", "ProfileList\\b", "SOFTWARE", None),
        ]
        conn = make_db(rows)

        hidden = summary_blocks(summary.render(conn, 1, {"sections": ["users"]}))
        assert "Alice" in hidden[0][1] and "systemprofile" not in hidden[0][1]
        assert "Bob" in hidden[1][1] and "LocalService" not in hidden[1][1]

        shown = summary_blocks(
            summary.render(conn, 1, {"sections": ["users"], "show_system_profiles": True})
        )
        assert "systemprofile" in shown[0][1] and "LocalService" not in shown[0][1]
        assert "LocalService" in shown[1][1] and "systemprofile" not in shown[1][1]

    def test_partition_with_only_hidden_system_profiles_gives_no_block(self, summary):
        rows = [
            (1, "system:user_profile", "ProfileImagePath", "Alice", "ProfileList\\a", "SOFTWARE", None),
            (2, "system:user_profile", "ProfileImagePath", "systemprofile", "ProfileList\\S-1-5-18", "SOFTWARE", None),
        ]
        conn = make_db(rows)

        html = summary.render(conn, 1, {"sections": ["users"]})
        assert "partition-title" not in html
        assert "Alice" in html

        html = summary.render(conn, 1, {"sections": ["users"], "show_system_profiles": True})
        assert [heading for heading, _ in summary_blocks(html)] == ["Partition 1", "Partition 2"]

    def test_software_limit_applies_to_every_block(self, summary):
        many = [
            (1, "system:installed_software", "DisplayName", f"App {i:02d}", f"Uninstall\\App{i}", "SOFTWARE", None)
            for i in range(25)
        ]
        few = [
            (2, "system:installed_software", "DisplayName", f"Tool {i}", f"Uninstall\\Tool{i}", "SOFTWARE", None)
            for i in range(3)
        ]
        conn = make_db(many + few)

        html = summary.render(conn, 1, {"sections": ["installed_software"], "software_limit": "20"})

        blocks = summary_blocks(html)
        assert len(blocks) == 2
        assert "showing 20 of 25" in blocks[0][1]
        assert "... and 5 more items not shown" in blocks[0][1]
        assert "App 19" in blocks[0][1] and "App 20" not in blocks[0][1]
        assert "showing" not in blocks[1][1].split("<style>")[0]
        assert "(3)" in blocks[1][1]
        for i in range(3):
            assert f"Tool {i}" in blocks[1][1]

    def test_show_paths_applies_to_every_block(self, summary):
        conn = make_db(WINDOWS_NEW + WINDOWS_OLD)

        without = summary.render(conn, 1, {"sections": ["users"]})
        assert "ProfileList" not in without

        blocks = summary_blocks(summary.render(conn, 1, {"sections": ["users"], "show_paths": True}))
        assert "ProfileList\\S-1-5-21-new" in blocks[0][1]
        assert "ProfileList\\S-1-5-21-old" in blocks[1][1]
        assert "ProfileList\\S-1-5-21-old" not in blocks[0][1]

    def test_evidence_values_stay_escaped_in_blocks(self, summary):
        rows = [
            (1, "system:computer_name", "ComputerName", "<script>alert(1)</script>", "p", "SYSTEM", None),
            (2, "system:computer_name", "ComputerName", "<b>PC</b>", "p", "SYSTEM", None),
        ]
        conn = make_db(rows)

        html = summary.render(conn, 1, {"sections": ["system_info"]})

        assert len(summary_blocks(html)) == 2
        assert "<script>alert(1)</script>" not in html
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
        assert "<b>PC</b>" not in html

    def test_rendering_twice_gives_identical_html(self, summary):
        rows = on_partition(WINDOWS_OLD, None) + WINDOWS_OLD + WINDOWS_NEW
        config = {"sections": ALL_SECTIONS, "show_paths": True}

        first = summary.render(make_db(rows), 1, dict(config))
        second = summary.render(make_db(rows), 1, dict(config))

        assert first == second
        assert [heading for heading, _ in summary_blocks(first)] == [
            "Partition 1", "Partition 3", "Partition not recorded",
        ]

    def test_block_content_does_not_depend_on_insert_order(self, summary):
        """Interleaved rows of two partitions give the same blocks as separate ones."""
        interleaved = [row for pair in zip(WINDOWS_OLD, WINDOWS_NEW) for row in pair]
        interleaved += WINDOWS_NEW[len(WINDOWS_OLD):]
        config = {"sections": ALL_SECTIONS}

        html = summary.render(make_db(interleaved), 1, dict(config))

        assert html == summary.render(make_db(WINDOWS_NEW + WINDOWS_OLD), 1, dict(config))

    def test_query_returns_the_partition(self, summary):
        conn = make_db(WINDOWS_NEW[:1] + on_partition(WINDOWS_NEW[:1], None))
        assert sorted(
            (ind["partition_index"] for ind in summary._query_indicators(conn, 1)),
            key=partition_sort_key,
        ) == [1, None]

        legacy = make_db(WINDOWS_NEW[:2], partition_column=False)
        indicators = summary._query_indicators(legacy, 1)
        assert len(indicators) == 2
        assert all(ind["partition_index"] is None for ind in indicators)

    def test_sam_only_users_are_listed_in_a_fixed_order(self, summary):
        """Accounts without a profile come from a set: they are sorted by name."""
        names = ["Zed", "Administrator", "mike", "Bob", "Guest", "Yann", "Carol"]
        rows = [
            (1, "system:local_user", "Names", name, f"SAM\\Names\\{name}", "SAM", None)
            for name in names
        ]
        conn = make_db(rows)

        users = summary._build_users(summary._query_indicators(conn, 1))

        assert [u["username"] for u in users["users"]] == sorted(names)


# =============================================================================
# Installed Applications
# =============================================================================


def software(partition: Optional[int], name: str, **extra: Any) -> Row:
    return (partition, "system:installed_software", "DisplayName", name,
            f"Uninstall\\{name}", "SOFTWARE", extra or None)


def app_rows(html: str) -> List[Tuple[Optional[str], str]]:
    """(partition cell, software name) of every table row, in page order."""
    rows = []
    for tr in re.findall(r"<tr>(.*?)</tr>", html.split("<tbody>")[1], flags=re.S):
        name = re.search(r'<span class="software-name">(.*?)</span>', tr, flags=re.S)
        if not name:
            continue
        partition = re.search(r'<td class="col-partition">(.*?)</td>', tr, flags=re.S)
        rows.append((partition.group(1) if partition else None, name.group(1)))
    return rows


def header_cells(html: str) -> List[str]:
    return re.findall(r"<th\b[^>]*>(.*?)</th>", html, flags=re.S)


@pytest.fixture
def apps() -> InstalledApplicationsModule:
    return InstalledApplicationsModule()


class TestInstalledApplicationsPartitions:
    """A Partition column, only with rows of more than one partition."""

    def test_two_partitions_give_a_partition_column(self, apps):
        conn = make_db([
            software(3, "Zeta"),
            software(1, "Mozilla Firefox"),
            software(3, "alpha"),
            software(1, "7-Zip"),
        ])

        html = apps.render(conn, 1, {})

        assert header_cells(html) == [
            "Partition", "Software Name", "Publisher", "Version", "Install Date (local date)", "Size",
        ]
        # Partition by partition, by name inside a partition (as before)
        assert app_rows(html) == [
            ("1", "7-Zip"), ("1", "Mozilla Firefox"), ("3", "alpha"), ("3", "Zeta"),
        ]
        assert 'class="installed-applications-table has-partition"' in html

    def test_same_name_on_two_partitions_is_listed_twice(self, apps):
        conn = make_db([
            software(2, "Google Chrome", version="49.0", publisher="Google Old"),
            software(1, "Google Chrome", version="120.0", publisher="Google New"),
        ])

        html = apps.render(conn, 1, {})

        assert app_rows(html) == [("1", "Google Chrome"), ("2", "Google Chrome")]
        # Each row keeps its own values
        assert html.index("120.0") < html.index("49.0")
        assert html.index("Google New") < html.index("Google Old")

    def test_not_recorded_rows_are_listed_last(self, apps):
        conn = make_db([
            software(None, "Aardvark"),
            software(2, "Beta"),
            software(None, "Zulu"),
            software(0, "Gamma"),
        ])

        html = apps.render(conn, 1, {})

        assert app_rows(html) == [
            ("0", "Gamma"), ("2", "Beta"), ("Not recorded", "Aardvark"), ("Not recorded", "Zulu"),
        ]

    def test_german_labels(self, apps):
        conn = make_db([software(None, "Aardvark"), software(2, "Beta")])
        config = {"_locale": "de", "_translations": get_translations("de")}

        html = apps.render(conn, 1, config)

        assert header_cells(html)[0] == "Partition"
        assert app_rows(html) == [("2", "Beta"), ("Nicht erfasst", "Aardvark")]

    def test_one_partition_has_no_column_and_equals_output_without_partition(self, apps):
        rows = [
            software(1, "Mozilla Firefox", version="121.0", size_kb=204800),
            software(1, "7-Zip", publisher="Igor Pavlov", install_date="20240115"),
            software(1, "google chrome", install_location="C:\\Program Files\\Google"),
        ]
        legacy = make_db(rows, partition_column=False)
        for config in (
            {},
            {"limit": "25", "section_title": "Apps", "show_filter_info": True},
            {"show_publisher": False, "show_size": False, "_locale": "de",
             "_translations": get_translations("de"), "_date_format": "us"},
        ):
            expected = apps.render(legacy, 1, dict(config))
            assert "col-partition" not in expected
            assert "has-partition" not in expected
            assert "Partition" not in expected
            assert "module-error" not in expected

            for partition in (0, 1, 7, None):
                conn = make_db(on_partition(rows, partition))
                assert apps.render(conn, 1, dict(config)) == expected

    def test_no_rows_keep_the_empty_message_without_column(self, apps):
        html = apps.render(make_db([]), 1, {})

        assert "col-partition" not in html
        assert 'colspan="5"' in html
        assert "No installed applications found" in html
        assert html == apps.render(make_db([], partition_column=False), 1, {})

    def test_tag_filter_decides_on_the_listed_rows(self, apps):
        conn = make_db([
            software(1, "Alpha"), software(1, "Beta"), software(2, "Gamma"), software(2, "Delta"),
        ])
        tag_rows(conn, "one", "installed_software", ["Alpha", "Beta"])
        tag_rows(conn, "both", "installed_software", ["Beta", "Delta"])

        # Tagged rows of one partition only: no column
        html = apps.render(conn, 1, {"tag_filter": "one"})
        assert "col-partition" not in html
        assert app_rows(html) == [(None, "Alpha"), (None, "Beta")]

        # Tagged rows of both partitions: column
        html = apps.render(conn, 1, {"tag_filter": "both"})
        assert app_rows(html) == [("1", "Beta"), ("2", "Delta")]

        html = apps.render(conn, 1, {"tag_filter": "any_tag"})
        assert app_rows(html) == [("1", "Alpha"), ("1", "Beta"), ("2", "Delta")]

    def test_limit_picks_the_same_rows_as_before_then_lists_by_partition(self, apps):
        conn = make_db([
            software(2, "A"), software(1, "B"), software(2, "C"), software(1, "D"), software(1, "E"),
        ])

        html = apps.render(conn, 1, {"limit": "3", "show_filter_info": True})

        # The first three by name (A, B, C), listed partition by partition
        assert app_rows(html) == [("1", "B"), ("2", "A"), ("2", "C")]
        assert "showing 3 of 5" in html
        assert "(5 applications)" in html

    def test_limit_that_leaves_rows_of_one_partition_shows_no_column(self, apps):
        conn = make_db([software(1, "A"), software(1, "B"), software(2, "C")])

        html = apps.render(conn, 1, {"limit": "2"})

        assert "col-partition" not in html
        assert app_rows(html) == [(None, "A"), (None, "B")]

    def test_optional_columns_still_work_with_the_partition_column(self, apps):
        conn = make_db([software(1, "A"), software(2, "B")])

        html = apps.render(conn, 1, {"show_publisher": False, "show_version": False,
                                     "show_install_date": False, "show_size": False})

        assert header_cells(html) == ["Partition", "Software Name"]

    def test_evidence_values_stay_escaped(self, apps):
        conn = make_db([
            software(1, "<script>alert(1)</script>", publisher="<b>x</b>"),
            software(2, "Other"),
        ])

        html = apps.render(conn, 1, {})

        assert "col-partition" in html
        assert "<script>alert(1)</script>" not in html
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
        assert "<b>x</b>" not in html

    def test_rendering_twice_gives_identical_html(self, apps):
        rows = [
            software(None, "Chrome"), software(2, "Chrome"), software(1, "Chrome"),
            software(2, "7-Zip"), software(1, "Zeta"),
        ]

        first = apps.render(make_db(rows), 1, {})
        second = apps.render(make_db(rows), 1, {})

        assert first == second
        assert app_rows(first) == [
            ("1", "Chrome"), ("1", "Zeta"), ("2", "7-Zip"), ("2", "Chrome"),
            ("Not recorded", "Chrome"),
        ]

    def test_order_does_not_depend_on_insert_order(self, apps):
        rows = [
            software(2, "Chrome"), software(1, "Chrome"), software(None, "Chrome"),
            software(1, "Alpha"), software(2, "Alpha"),
        ]

        assert apps.render(make_db(rows), 1, {}) == apps.render(make_db(rows[::-1]), 1, {})


# =============================================================================
# Application Execution
# =============================================================================


def execution(partition: Optional[int], path: str, **extra: Any) -> Row:
    return (partition, "execution:user_assist", "execution:user_assist", path,
            "UserAssist\\{GUID}\\Count", "C:\\Users\\John\\NTUSER.DAT", extra or None)


def exec_rows(html: str) -> List[Tuple[Optional[str], str]]:
    """(partition cell, application path) of every table row, in page order."""
    rows = []
    for tr in re.findall(r"<tr>(.*?)</tr>", html.split("<tbody>")[1], flags=re.S):
        path = re.search(r'<td class="col-app-path">(.*?)</td>', tr, flags=re.S)
        if not path:
            continue
        partition = re.search(r'<td class="col-partition">(.*?)</td>', tr, flags=re.S)
        rows.append((partition.group(1) if partition else None, path.group(1)))
    return rows


@pytest.fixture
def executions() -> ApplicationExecutionModule:
    return ApplicationExecutionModule()


class TestApplicationExecutionPartitions:
    """A Partition column, only with rows of more than one partition."""

    def test_two_partitions_give_a_partition_column(self, executions):
        conn = make_db([
            execution(3, "C:\\old-late.exe", last_run_utc="2015-06-01T10:00:00+00:00", run_count=1),
            execution(1, "C:\\new-early.exe", last_run_utc="2024-01-01T10:00:00+00:00", run_count=5),
            execution(3, "C:\\old-early.exe", last_run_utc="2015-01-01T10:00:00+00:00", run_count=9),
            execution(1, "C:\\new-late.exe", last_run_utc="2024-06-01T10:00:00+00:00", run_count=2),
        ])

        html = executions.render(conn, 1, {})

        assert header_cells(html) == ["Partition", "Application Path", "Last Run (UTC)"]
        # Partition by partition, newest run first inside a partition (as before)
        assert exec_rows(html) == [
            ("1", "C:\\new-late.exe"), ("1", "C:\\new-early.exe"),
            ("3", "C:\\old-late.exe"), ("3", "C:\\old-early.exe"),
        ]
        assert 'class="application-execution-table has-partition"' in html

    def test_same_program_on_two_partitions_is_listed_twice(self, executions):
        conn = make_db([
            execution(2, "C:\\chrome.exe", run_count=3, last_run_utc="2015-06-01T10:00:00+00:00"),
            execution(1, "C:\\chrome.exe", run_count=150, last_run_utc="2015-06-01T10:00:00+00:00"),
        ])

        html = executions.render(conn, 1, {"show_run_count": True})

        assert exec_rows(html) == [("1", "C:\\chrome.exe"), ("2", "C:\\chrome.exe")]
        counts = re.findall(r'<td class="col-run-count">(.*?)</td>', html)
        assert counts == ["150", "3"]

    def test_not_recorded_rows_are_listed_last(self, executions):
        conn = make_db([
            execution(None, "C:\\legacy.exe", last_run_utc="2030-01-01T00:00:00+00:00"),
            execution(2, "C:\\two.exe", last_run_utc="2020-01-01T00:00:00+00:00"),
            execution(0, "C:\\zero.exe", last_run_utc="2010-01-01T00:00:00+00:00"),
        ])

        html = executions.render(conn, 1, {})

        assert exec_rows(html) == [
            ("0", "C:\\zero.exe"), ("2", "C:\\two.exe"), ("Not recorded", "C:\\legacy.exe"),
        ]

    def test_german_labels(self, executions):
        conn = make_db([execution(None, "C:\\legacy.exe"), execution(2, "C:\\two.exe")])
        config = {"_locale": "de", "_translations": get_translations("de")}

        html = executions.render(conn, 1, config)

        assert header_cells(html)[0] == "Partition"
        assert exec_rows(html) == [("2", "C:\\two.exe"), ("Nicht erfasst", "C:\\legacy.exe")]

    def test_one_partition_has_no_column_and_equals_output_without_partition(self, executions):
        rows = [
            execution(1, "C:\\chrome.exe", decoded_path="C:\\Program Files\\chrome.exe",
                      run_count=150, focus_count=120, focus_time_ms=9300000,
                      last_run_utc="2024-07-28T14:30:00+00:00"),
            execution(1, "C:\\explorer.exe", run_count=45, focus_time="0:45:00",
                      last_run="2024-07-29 10:15:00"),
            execution(1, "C:\\plain.exe"),
        ]
        legacy = make_db(rows, partition_column=False)
        for config in (
            {},
            {"show_run_count": True, "show_focus_time": True, "show_focus_count": True,
             "show_source": True, "section_title": "Exec"},
            {"section_description": "Custom", "_locale": "de",
             "_translations": get_translations("de"), "_date_format": "us"},
        ):
            expected = executions.render(legacy, 1, dict(config))
            assert "col-partition" not in expected
            assert "has-partition" not in expected
            assert "Partition" not in expected
            assert "module-error" not in expected

            for partition in (0, 1, 7, None):
                conn = make_db(on_partition(rows, partition))
                assert executions.render(conn, 1, dict(config)) == expected

    def test_no_rows_keep_the_empty_message_without_column(self, executions):
        html = executions.render(make_db([]), 1, {})

        assert "col-partition" not in html
        assert 'colspan="2"' in html
        assert "No application execution entries found" in html
        assert html == executions.render(make_db([], partition_column=False), 1, {})

    def test_tag_filter_decides_on_the_listed_rows(self, executions):
        conn = make_db([
            execution(1, "C:\\a.exe"), execution(1, "C:\\b.exe"),
            execution(2, "C:\\c.exe"), execution(2, "C:\\d.exe"),
        ])
        tag_rows(conn, "one", "app_execution", ["C:\\a.exe", "C:\\b.exe"])
        tag_rows(conn, "both", "app_execution", ["C:\\b.exe", "C:\\d.exe"])

        html = executions.render(conn, 1, {"tag_filter": "one"})
        assert "col-partition" not in html
        assert exec_rows(html) == [(None, "C:\\a.exe"), (None, "C:\\b.exe")]

        html = executions.render(conn, 1, {"tag_filter": "both"})
        assert exec_rows(html) == [("1", "C:\\b.exe"), ("2", "C:\\d.exe")]

        html = executions.render(conn, 1, {"tag_filter": "any_tag"})
        assert exec_rows(html) == [("1", "C:\\a.exe"), ("1", "C:\\b.exe"), ("2", "C:\\d.exe")]

    def test_optional_columns_still_work_with_the_partition_column(self, executions):
        conn = make_db([execution(1, "C:\\a.exe"), execution(2, "C:\\b.exe")])

        html = executions.render(conn, 1, {"show_run_count": True, "show_focus_time": True,
                                           "show_focus_count": True, "show_source": True})

        assert header_cells(html) == [
            "Partition", "Application Path", "Run Count", "Last Run (UTC)",
            "Focus Time", "Focus Count", "Source",
        ]
        assert html.count('<td class="col-source">NTUSER.DAT</td>') == 2

    def test_evidence_values_stay_escaped(self, executions):
        conn = make_db([
            execution(1, "C:\\<script>alert(1)</script>.exe"),
            execution(2, "C:\\other.exe"),
        ])

        html = executions.render(conn, 1, {})

        assert "col-partition" in html
        assert "<script>alert(1)</script>" not in html
        assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html

    def test_rendering_twice_gives_identical_html(self, executions):
        rows = [
            execution(None, "C:\\chrome.exe", run_count=1),
            execution(2, "C:\\chrome.exe", run_count=1),
            execution(1, "C:\\chrome.exe", run_count=1),
            execution(2, "C:\\a.exe"),
            execution(1, "C:\\z.exe"),
        ]

        first = executions.render(make_db(rows), 1, {})
        second = executions.render(make_db(rows), 1, {})

        assert first == second
        assert [partition for partition, _ in exec_rows(first)] == [
            "1", "1", "2", "2", "Not recorded",
        ]

    def test_order_does_not_depend_on_insert_order(self, executions):
        rows = [
            execution(2, "C:\\chrome.exe", run_count=1),
            execution(1, "C:\\chrome.exe", run_count=1),
            execution(None, "C:\\chrome.exe", run_count=1),
            execution(1, "C:\\alpha.exe"),
            execution(2, "C:\\alpha.exe"),
        ]

        assert executions.render(make_db(rows), 1, {}) == executions.render(
            make_db(rows[::-1]), 1, {}
        )
