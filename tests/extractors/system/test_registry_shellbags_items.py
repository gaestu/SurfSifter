"""Registry Reader: the shell items of a ``BagMRU`` value (issue #17).

The items are built after the format (``tests/fixtures/registry_artifacts.py``)
and decoded with libfwsi through the code of regipy's shellbags plugin
(``extractors/system/registry/shellbags.py``). On real hives the decoding was
checked by hand against dissect.
"""
from __future__ import annotations

import sys
from datetime import datetime, timezone

import pytest

from extractors.system.registry import shellbags
from extractors.system.registry.shellbags import (
    ShellItemError,
    ShellItemsUnavailable,
    decode_shell_items,
    join_path,
    mru_positions,
)
from tests.fixtures.registry_artifacts import (
    ITEM_ACCESSED,
    ITEM_CREATED,
    ITEM_MODIFIED,
    PICTURES,
    UNREADABLE_ITEM,
    folder_item,
    item_list,
    mru_list,
    root_folder_item,
    volume_item,
)


def utc(moment: datetime) -> datetime:
    return moment.replace(tzinfo=timezone.utc)


class TestDecode:
    def test_root_folder_is_named_by_its_guid(self):
        (item,) = decode_shell_items(item_list(root_folder_item()))

        assert (item.segment, item.shell_type, item.item_class) == (
            "My Computer", "Root Folder", "root_folder",
        )
        assert (item.class_type, item.named, item.notes) == (0x1F, True, [])
        assert (item.modified, item.created, item.accessed) == (None, None, None)

    def test_root_folder_with_a_guid_regipy_does_not_know(self):
        guid = bytes(range(1, 17))

        (item,) = decode_shell_items(item_list(root_folder_item(guid)))

        assert item.shell_type == "Root Folder"
        assert item.segment == "{04030201-0605-0807-090a-0b0c0d0e0f10}"
        assert item.named is True

    def test_drive(self):
        (item,) = decode_shell_items(item_list(volume_item("D:\\")))

        assert (item.segment, item.shell_type, item.item_class, item.class_type) == (
            "D:\\", "Volume", "volume", 0x2F,
        )

    def test_folder_has_its_long_name_and_three_times_in_utc(self):
        data = item_list(folder_item(PICTURES, ITEM_MODIFIED, ITEM_CREATED, ITEM_ACCESSED))

        (item,) = decode_shell_items(data)

        # The long name of the extension block, not the short one
        assert item.segment == PICTURES
        assert (item.shell_type, item.item_class, item.class_type) == (
            "Directory", "file_entry", 0x31,
        )
        assert item.modified == utc(ITEM_MODIFIED)
        assert item.created == utc(ITEM_CREATED)
        assert item.accessed == utc(ITEM_ACCESSED)
        assert item.notes == []

    def test_time_stored_as_0_is_no_time_and_no_note(self):
        """libfwsi refuses the number 0 as a date ("unsupported month")."""
        (item,) = decode_shell_items(item_list(folder_item("Empty", None, None, None)))

        assert (item.modified, item.created, item.accessed) == (None, None, None)
        assert item.notes == []

    def test_one_time_of_three(self):
        (item,) = decode_shell_items(item_list(folder_item("Part", ITEM_MODIFIED, None, None)))

        assert (item.modified, item.created, item.accessed) == (utc(ITEM_MODIFIED), None, None)

    def test_several_items_of_one_value(self):
        data = item_list(
            volume_item("D:\\"), folder_item("Docs", ITEM_MODIFIED, ITEM_CREATED, ITEM_ACCESSED),
        )

        items = decode_shell_items(data)

        assert [(item.segment, item.shell_type) for item in items] == [
            ("D:\\", "Volume"), ("Docs", "Directory"),
        ]

    def test_end_mark_alone_holds_no_item(self):
        assert decode_shell_items(item_list()) == []

    def test_item_libfwsi_has_no_name_for(self):
        # Class type 0x99: none of the kinds libfwsi knows
        data = item_list(b"\x08\x00\x99\x00\x01\x02\x03\x04")

        (item,) = decode_shell_items(data)

        assert item.shell_type == "unknown"
        assert item.named is False
        assert item.segment.startswith("<UNKNOWN: 0x")

    @pytest.mark.parametrize(
        "data", [UNREADABLE_ITEM, b"\x05\x00\xff", b"\x14\x00\x1f", b"\x01"],
        ids=["no item", "size past the end", "cut short", "one byte"],
    )
    def test_bytes_that_are_no_item_list(self, data):
        with pytest.raises(ShellItemError):
            decode_shell_items(data)


class TestRegipyPlugin:
    """The two functions of regipy's plugin that the decoding calls: an
    update of regipy that renames them fails here, not at an ingestion."""

    def test_functions_are_there(self):
        from regipy.plugins.usrclass.shellbags_usrclass import ShellBagUsrclassPlugin

        assert callable(ShellBagUsrclassPlugin._get_shell_item_type)
        assert callable(ShellBagUsrclassPlugin._parse_shell_item_path_segment)

    def test_segment_function_takes_the_class_in_place_of_an_instance(self):
        import pyfwsi
        from regipy.plugins.usrclass.shellbags_usrclass import ShellBagUsrclassPlugin

        items = pyfwsi.item_list()
        items.copy_from_byte_stream(item_list(volume_item("C:\\")), ascii_codepage="cp1252")
        (raw,) = list(items.items)

        assert ShellBagUsrclassPlugin._get_shell_item_type(raw) == "Volume"
        assert ShellBagUsrclassPlugin._parse_shell_item_path_segment(
            ShellBagUsrclassPlugin, raw
        ) == ("C:\\", None, None)


class TestUnavailable:
    @pytest.mark.parametrize("module", ["pyfwsi", "pyfwps"])
    def test_missing_library_is_said_by_name(self, monkeypatch, module):
        monkeypatch.setattr(shellbags, "_decoder", None)
        monkeypatch.setitem(sys.modules, module, None)

        with pytest.raises(ShellItemsUnavailable) as raised:
            shellbags.check_available()
        assert module in str(raised.value)
        with pytest.raises(ShellItemsUnavailable):
            decode_shell_items(item_list(volume_item()))

    def test_plugin_without_the_functions(self, monkeypatch):
        from regipy.plugins.usrclass.shellbags_usrclass import ShellBagUsrclassPlugin

        monkeypatch.setattr(shellbags, "_decoder", None)
        monkeypatch.delattr(ShellBagUsrclassPlugin, "_parse_shell_item_path_segment")

        with pytest.raises(ShellItemsUnavailable) as raised:
            shellbags.check_available()
        assert "_parse_shell_item_path_segment" in str(raised.value)


class TestPathAndMru:
    @pytest.mark.parametrize(
        "parent, segment, joined",
        [
            ("", "My Computer", "My Computer"),
            ("My Computer", "C:\\", "My Computer\\C:\\"),
            # A drive brings its own separator
            ("My Computer\\C:\\", "Users", "My Computer\\C:\\Users"),
            ("My Computer\\C:\\Users", "Example", "My Computer\\C:\\Users\\Example"),
            ("C:\\", "<UNREADABLE>", "C:\\<UNREADABLE>"),
        ],
    )
    def test_join(self, parent, segment, joined):
        assert join_path(parent, segment) == joined

    def test_mru_list_ends_at_its_end_mark(self):
        assert mru_positions(mru_list(2, 0, 1)) == [2, 0, 1]
        assert mru_positions(mru_list()) == []
        assert mru_positions(mru_list(1) + b"\x05\x00\x00\x00") == [1]

    def test_mru_list_without_an_end_mark_or_with_a_rest(self):
        assert mru_positions(b"\x03\x00\x00\x00\x01\x00\x00\x00") == [3, 1]
        assert mru_positions(b"\x03\x00\x00\x00\x01\x00") == [3]
        assert mru_positions(b"") == []

    @pytest.mark.parametrize("data", [None, 7, "0100"])
    def test_mru_list_that_is_no_bytes(self, data):
        assert mru_positions(data) is None
