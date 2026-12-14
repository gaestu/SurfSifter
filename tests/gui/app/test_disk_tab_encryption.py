"""The encryption signature of a partition in the Disk tab and the disk layout (issue #43).

``list_ewf_partitions`` gives every partition ``encryption_type``
("bitlocker", "luks" or "none"); partition info stored before that has no
such key. The Disk tab shows it in the column "Encryption", the disk layout
in its table and with a colour of its own in the partition bar.
"""
from __future__ import annotations

import json

import pytest
from PySide6.QtGui import QColor

from app.common.widgets.disk_layout import DiskLayoutWidget, PartitionBarWidget
from app.common.widgets.disk_tab import DiskTabWidget
from tests.fixtures.markup_text import label_shows

pytestmark = pytest.mark.gui_offscreen

RED = QColor(211, 47, 47)
ORANGE = QColor(255, 152, 0)
GRAY = QColor(158, 158, 158)
GREEN = QColor(76, 175, 80)
BLUE = QColor(0, 120, 212)


def _partition(index, description, encryption_type=..., readable=True):
    part = {
        "index": index,
        "addr": index + 1,
        "offset": index * 1048576,
        "length": 1048576,
        "block_size": 512,
        "description": description,
        "filesystem_readable": readable,
        "root_file_count": 3 if readable else None,
    }
    if encryption_type is not ...:
        part["encryption_type"] = encryption_type
    return part


PARTITIONS = [
    _partition(1, "EFI system partition", "none"),
    _partition(2, "Basic data partition", "bitlocker", readable=False),
    _partition(3, "Linux filesystem", "luks", readable=False),
    _partition(4, "Basic data partition"),  # stored before the check existed
    _partition(5, "Basic data partition", "unreadable", readable=False),
]
EXPECTED = ["Not detected", "BitLocker", "LUKS", "Not checked", "Could not be read"]


def _header_texts(table):
    return [table.horizontalHeaderItem(column).text() for column in range(table.columnCount())]


@pytest.mark.parametrize("selection_enabled", [True, False])
def test_disk_tab_has_an_encryption_column_after_the_filesystem_column(qtbot, selection_enabled):
    widget = DiskTabWidget()
    qtbot.addWidget(widget)
    widget.set_selection_enabled(selection_enabled)

    widget.set_partitions(PARTITIONS, "image")

    table = widget.partition_table
    assert _header_texts(table) == ["Scan", "Partition", "Size", "Type", "Filesystem", "Encryption", "Files"]
    assert [table.item(row, 5).text() for row in range(table.rowCount())] == EXPECTED
    # The other columns are where they were
    assert [table.item(row, 4).text() for row in range(table.rowCount())] == ["Yes", "No", "No", "Yes", "No"]
    assert [table.item(row, 6).text() for row in range(table.rowCount())] == ["3", "-", "-", "3", "-"]
    assert table.isColumnHidden(0) is (not selection_enabled)
    assert not any(table.isColumnHidden(column) for column in range(1, 7))
    tooltip = table.horizontalHeaderItem(5).toolTip()
    assert "Rescan Partitions" in tooltip
    assert "Could not be read: the first 512 bytes of the partition could not be read" in tooltip
    assert "encryption of another kind is not checked" in tooltip


def test_disk_tab_selection_still_reads_the_partition_numbers(qtbot):
    widget = DiskTabWidget()
    qtbot.addWidget(widget)
    widget.set_partitions(PARTITIONS, "image", current_selections=[2, 4])

    assert widget.get_selected_partitions() == [2, 4]
    assert widget.partition_table.columnCount() == 7


def test_disk_layout_table_has_the_encryption(qtbot):
    widget = DiskLayoutWidget()
    qtbot.addWidget(widget)

    widget.set_partitions(json.dumps(PARTITIONS), "image")

    # One cell per line in the rendered table
    lines = [line for line in label_shows(widget.details_label).splitlines() if line.strip()]
    header_end = lines.index("Encryption") + 1
    assert lines[header_end - 5:header_end] == ["ID", "Size", "Type", "Offset", "Encryption"]
    rows = [lines[start:start + 5] for start in range(header_end, len(lines), 5)]
    assert [(row[0], row[2], row[4]) for row in rows] == [
        (str(part["index"]), part["description"], text) for part, text in zip(PARTITIONS, EXPECTED)
    ]


def test_partition_bar_colour_of_a_signature_and_the_others_unchanged():
    cases = [
        (_partition(2, "Basic data partition", "bitlocker"), RED),
        (_partition(3, "Linux filesystem", "luks"), RED),
        # A To Go volume with a FAT description gets the colour of a signature
        (_partition(1, "Win95 FAT32 (0x0c)", "bitlocker"), RED),
        # Without a signature, or not checked, the colour of the type as before
        (_partition(1, "Win95 FAT32 (0x0c)", "none"), GREEN),
        (_partition(1, "NTFS / exFAT (0x07)", "none"), BLUE),
        (_partition(2, "Basic data partition", "none"), GRAY),
        (_partition(2, "Basic data partition"), GRAY),
        # Nothing was checked: no colour of a signature
        (_partition(2, "Basic data partition", "unreadable"), GRAY),
        (_partition(1, "EFI system partition", "none"), ORANGE),
    ]
    assert [PartitionBarWidget._get_partition_color(part) for part, _ in cases] == [color for _, color in cases]
    # The colour of a signature is used for nothing else
    others = {PartitionBarWidget._get_partition_color(_partition(1, description)).rgb() for description in (
        "NTFS", "FAT32", "EFI system partition", "Windows recovery", "Linux filesystem", "Basic data partition",
    )}
    assert RED.rgb() not in others
