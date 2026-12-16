"""The entry of an image without a partition table in the Overview tab (issue #209).

``list_ewf_partitions`` now gives this entry the media size of the image
and ``filesystem_readable`` from the attempt to open its file system
(``tests/core/test_volume_image_partition_entry.py`` shows it on real
images). Here the Disk & Partitions part of the Overview tab gets an entry
with exactly these fields: the bar has a block for it, the total size is
its size, and **Filesystem** says what the entry says. An entry stored
before #209 (size 0, always readable) has no block, as the wiki says.
"""
from __future__ import annotations

import pytest
from PySide6.QtGui import QColor

from app.common.widgets.disk_tab import DiskTabWidget
from tests.fixtures.markup_text import label_shows

pytestmark = pytest.mark.gui_offscreen

MEDIA_SIZE = 8 * 1024 * 1024
RED = QColor(211, 47, 47)
GRAY = QColor(158, 158, 158)


def _entry(length=MEDIA_SIZE, readable=True, encryption_type="none"):
    """The entry of an image without a partition table, as list_ewf_partitions gives it."""
    return {
        "index": 0,
        "addr": 0,
        "offset": 0,
        "length": length,
        "block_size": 4096 if readable else 512,
        "description": "Direct Filesystem",
        "filesystem_readable": readable,
        "encryption_type": encryption_type,
        "root_file_count": None,
    }


def _shown(qtbot, entry):
    widget = DiskTabWidget()
    qtbot.addWidget(widget)
    widget.resize(800, 600)
    widget.set_partitions([entry], "volume")
    widget.show()
    qtbot.waitExposed(widget)
    return widget


def _bar_colour(widget) -> QColor:
    """The colour of the bar at a quarter of its width: inside the one block,
    away from its label, which is drawn in the middle and whose glyph depends
    on the fonts of the host (#236)."""
    bar = widget.disk_layout.partition_bar
    image = bar.grab().toImage()
    return QColor(image.pixel(image.width() // 4, image.height() // 2))


@pytest.mark.parametrize(
    ("readable", "encryption_type", "filesystem", "colour"),
    [
        (True, "none", "Yes", GRAY),
        (False, "none", "No", GRAY),
        (False, "bitlocker", "No", RED),
        (False, "luks", "No", RED),
    ],
    ids=["readable", "not-readable", "bitlocker", "luks"],
)
def test_entry_of_a_volume_image_has_a_block_its_size_and_its_filesystem(
    qtbot, readable, encryption_type, filesystem, colour
):
    widget = _shown(qtbot, _entry(readable=readable, encryption_type=encryption_type))

    assert _bar_colour(widget).rgb() == colour.rgb()
    assert "Total Size: 8.00 MB" in label_shows(widget.disk_layout.details_label)
    table = widget.partition_table
    assert table.item(0, 2).text() == "8.00 MB"
    assert table.item(0, 4).text() == filesystem
    assert table.item(0, 6).text() == "-"


def test_entry_stored_before_the_change_has_no_block(qtbot):
    """Size 0 and Filesystem Yes until Rescan Partitions (an image added before #209)."""
    widget = _shown(qtbot, _entry(length=0, readable=True, encryption_type="bitlocker"))

    assert _bar_colour(widget).rgb() not in (RED.rgb(), GRAY.rgb())
    assert "Total Size: 0 B" in label_shows(widget.disk_layout.details_label)
    assert widget.partition_table.item(0, 2).text() == "0 B"
    assert widget.partition_table.item(0, 4).text() == "Yes"
