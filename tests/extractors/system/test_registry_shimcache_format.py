"""Registry Reader: the layouts of the ``AppCompatCache`` value (issue #18).

The values are built after the format descriptions that
``extractors/system/registry/shimcache.py`` names
(``tests/fixtures/registry_artifacts.py``). Real hives were at hand for
Windows 7 (32 bit) and Windows 10 / 11 only; there the parser was checked by
hand against regipy and dissect. The other layouts are tested with built
values alone.

Where regipy's parser (Mandiant's ShimCacheParser) reads a layout, the same
built value is also read with it, as a second reader of the same bytes.
"""
from __future__ import annotations

import struct
from datetime import datetime, timedelta, timezone

import pytest

from extractors.system.registry.shimcache import (
    LAYOUT_2003_VISTA,
    LAYOUT_WIN10,
    LAYOUT_WIN7,
    LAYOUT_WIN80,
    LAYOUT_WIN81,
    LAYOUT_XP,
    parse_appcompatcache,
)
from tests.fixtures.registry_artifacts import (
    FT_A,
    FT_B,
    table_value,
    tagged_entry,
    tagged_value,
    utf16,
    xp_value,
)

TOOL = "C:\\Program Files\\Made Up\\tool.exe"
CMD = "C:\\Windows\\System32\\cmd.exe"
PACKAGE = "00000000\t0001000200030004\t0005\tMadeUp.App_1a2b3c4d5e6f7"
WIN10 = b"10ts"
WIN80 = b"00ts"


def as_tuples(result):
    return [(entry.position, entry.path, entry.filetime) for entry in result.entries]


def regipy_entries(value: bytes):
    """What regipy's parser gives for the value: (path, time) per entry."""
    from regipy.plugins.system.external.ShimCacheParser import get_shimcache_entries

    return [
        (entry["path"], entry.get("last_mod_date", entry.get("last_mod_time")))
        for entry in get_shimcache_entries(value, as_json=False)
    ]


def utc(filetime: int) -> datetime:
    return datetime(1601, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=filetime // 10)


def same_second(ours, theirs) -> bool:
    return utc(ours).replace(microsecond=0) == theirs.replace(microsecond=0)


# ---------------------------------------------------------------------------
# Windows 10 and 11
# ---------------------------------------------------------------------------

class TestWindows10:
    @pytest.mark.parametrize("header_size", [0x30, 0x34])
    def test_entries_in_their_order_with_the_packaged_app(self, header_size):
        value = tagged_value(header_size, [
            tagged_entry(WIN10, TOOL, FT_A, win10=True, data=b"\x01\x02\x03\x04"),
            tagged_entry(WIN10, PACKAGE, 0, win10=True),
            tagged_entry(WIN10, CMD, FT_B, win10=True),
        ])

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert result.layout == LAYOUT_WIN10
        assert result.layout_text == "Windows 10 / 11"
        assert result.bits is None
        assert as_tuples(result) == [(0, TOOL, FT_A), (1, PACKAGE, 0), (2, CMD, FT_B)]
        assert result.entries[0].offset == header_size
        assert [entry.checksum_ok for entry in result.entries] == [True, True, True]
        # The layout has no flags, so no "executed" is read
        assert [entry.executed_flag for entry in result.entries] == [None, None, None]
        assert [entry.insert_flags for entry in result.entries] == [None, None, None]

    def test_regipy_leaves_out_the_entry_without_a_time(self):
        """The reason for a parser of our own: regipy's skips an entry whose
        time is 0, and every packaged app has none."""
        value = tagged_value(0x34, [
            tagged_entry(WIN10, TOOL, FT_A, win10=True),
            tagged_entry(WIN10, PACKAGE, 0, win10=True),
            tagged_entry(WIN10, CMD, FT_B, win10=True),
        ])

        theirs = regipy_entries(value)
        ours = parse_appcompatcache(value).entries

        assert [path for path, _time in theirs] == [TOOL, CMD]
        with_time = [entry for entry in ours if entry.filetime]
        assert [entry.path for entry in with_time] == [path for path, _time in theirs]
        assert all(same_second(e.filetime, t) for e, (_p, t) in zip(with_time, theirs))
        assert [entry.path for entry in ours] == [TOOL, PACKAGE, CMD]

    def test_second_entry_at_offset_128_is_still_windows_10(self):
        """A first entry of 76 bytes ends at 128, where Windows 8.1 has its
        first entry with the same signature."""
        first = tagged_entry(WIN10, "C:\\" + "a" * 22, FT_A, win10=True)
        assert 0x34 + len(first) == 128
        value = tagged_value(0x34, [first, tagged_entry(WIN10, CMD, FT_B, win10=True)])
        assert value[128:132] == WIN10

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert result.layout == LAYOUT_WIN10
        assert [entry.path for entry in result.entries] == ["C:\\" + "a" * 22, CMD]

    def test_wrong_checksum_is_reported_and_the_entry_kept(self):
        value = tagged_value(0x34, [
            tagged_entry(WIN10, TOOL, FT_A, win10=True, checksum=0x12345678),
            tagged_entry(WIN10, CMD, FT_B, win10=True),
        ])

        result = parse_appcompatcache(value)

        assert as_tuples(result) == [(0, TOOL, FT_A), (1, CMD, FT_B)]
        assert [entry.checksum_ok for entry in result.entries] == [False, True]
        assert result.problems == [
            "the checksum of entry 0 at offset 52 does not match its data; the entry "
            "was read as it is"
        ]

    def test_value_that_ends_inside_an_entry(self):
        whole = tagged_value(0x34, [
            tagged_entry(WIN10, TOOL, FT_A, win10=True),
            tagged_entry(WIN10, CMD, FT_B, win10=True),
        ])
        value = whole[:-5]

        result = parse_appcompatcache(value)

        assert as_tuples(result) == [(0, TOOL, FT_A)]
        (problem,) = result.problems
        assert problem.startswith("entry 1 at offset ")
        assert problem.endswith("reading stopped, the entries after it were not read")

    def test_bytes_that_are_no_entry_after_the_last_one(self):
        value = tagged_value(0x34, [tagged_entry(WIN10, TOOL, FT_A, win10=True)]) + b"junk" * 5

        result = parse_appcompatcache(value)

        assert as_tuples(result) == [(0, TOOL, FT_A)]
        (problem,) = result.problems
        assert problem.startswith("20 bytes after entry 0 (from offset ")
        assert problem.endswith("are no entry; entries may be missing")

    def test_zero_bytes_after_the_last_entry_are_not_reported(self):
        value = tagged_value(0x34, [tagged_entry(WIN10, TOOL, FT_A, win10=True)]) + bytes(40)

        result = parse_appcompatcache(value)

        assert as_tuples(result) == [(0, TOOL, FT_A)]
        assert result.problems == []

    def test_entry_too_short_for_its_fields_is_reported_and_the_next_read(self):
        # 4 bytes of entry data: a path size of 2 and a path, no time
        short = WIN10 + struct.pack("<II", 0, 4) + struct.pack("<H", 2) + utf16("a")
        value = tagged_value(0x34, [short, tagged_entry(WIN10, CMD, FT_B, win10=True)])

        result = parse_appcompatcache(value)

        assert as_tuples(result) == [(0, CMD, FT_B)]
        assert result.problems == [
            "entry 0 at offset 52 (4 bytes of data) is too short for its fields; it "
            "was not read"
        ]

    def test_path_that_is_no_utf16_is_marked(self):
        body = struct.pack("<H", 4) + b"\x41\x00\x00\xd8" + struct.pack("<QI", FT_A, 0)
        import binascii
        entry = WIN10 + struct.pack("<II", binascii.crc32(body) & 0xFFFFFFFF, len(body)) + body

        result = parse_appcompatcache(tagged_value(0x34, [entry]))

        assert result.problems == []
        assert result.entries[0].path == "A\ufffd"
        assert result.entries[0].path_replaced is True
        # The bytes as stored are kept
        assert result.entries[0].path_raw == b"\x41\x00\x00\xd8"

    def test_path_with_an_odd_number_of_bytes_is_marked_and_its_bytes_kept(self):
        import binascii
        body = struct.pack("<H", 3) + b"\x41\x00\x42" + struct.pack("<QI", FT_A, 0)
        entry = WIN10 + struct.pack("<II", binascii.crc32(body) & 0xFFFFFFFF, len(body)) + body

        result = parse_appcompatcache(tagged_value(0x34, [entry]))

        # The last byte is not in the path: no U+FFFD stands for it
        assert (result.entries[0].path, result.entries[0].path_replaced) == ("A", True)
        assert result.entries[0].path_raw == b"\x41\x00\x42"

    def test_path_that_is_utf16_keeps_no_second_copy(self):
        result = parse_appcompatcache(tagged_value(0x34, [tagged_entry(WIN10, CMD, FT_B, win10=True)]))

        assert (result.entries[0].path_replaced, result.entries[0].path_raw) == (False, None)

    def test_bytes_that_are_no_entry_where_the_first_is_looked_for(self):
        """No entry could be read: the report does not name an entry -1."""
        short = WIN10 + struct.pack("<II", 0, 4) + struct.pack("<H", 2) + utf16("a")

        result = parse_appcompatcache(tagged_value(0x34, [short]) + b"\x07" * 20)

        assert result.entries == []
        assert len(result.problems) == 2
        assert result.problems[1].startswith(
            "20 bytes where the first entry is looked for (from offset "
        )

    def test_header_without_entries(self):
        result = parse_appcompatcache(tagged_value(0x34, []))

        assert (result.layout, result.entries, result.problems) == (LAYOUT_WIN10, [], [])


# ---------------------------------------------------------------------------
# Windows 8.0 and 8.1
# ---------------------------------------------------------------------------

class TestWindows8:
    @pytest.mark.parametrize(
        "signature, layout", [(WIN80, LAYOUT_WIN80), (WIN10, LAYOUT_WIN81)],
    )
    def test_entries_with_package_and_flags(self, signature, layout):
        value = tagged_value(128, [
            tagged_entry(signature, TOOL, FT_A, win10=False, insert_flags=0x2, shim_flags=0x10000),
            tagged_entry(signature, "", FT_B, win10=False, package="MadeUp.App", insert_flags=0x1),
        ])

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert result.layout == layout
        assert as_tuples(result) == [(0, TOOL, FT_A), (1, "", FT_B)]
        first, second = result.entries
        assert (first.insert_flags, first.shim_flags, first.executed_flag) == (0x2, 0x10000, True)
        assert first.package is None
        assert (second.insert_flags, second.executed_flag, second.package) == (0x1, False, "MadeUp.App")
        assert first.offset == 128

    @pytest.mark.parametrize("signature", [WIN80, WIN10])
    def test_regipy_reads_the_same(self, signature):
        value = tagged_value(128, [
            tagged_entry(signature, TOOL, FT_A, win10=False, insert_flags=0x2),
            tagged_entry(signature, CMD, FT_B, win10=False),
        ])

        theirs = regipy_entries(value)
        ours = parse_appcompatcache(value).entries

        assert [entry.path for entry in ours] == [path for path, _time in theirs]
        assert all(same_second(e.filetime, t) for e, (_p, t) in zip(ours, theirs))

    def test_header_alone_is_a_cache_without_entries(self):
        result = parse_appcompatcache(tagged_value(128, []))

        assert (result.layout, result.entries, result.problems) == ("Windows 8.0 / 8.1", [], [])


# ---------------------------------------------------------------------------
# Windows 7 and Server 2008 R2
# ---------------------------------------------------------------------------

WIN7_FIRST = "\\??\\C:\\Windows\\system32\\notepad.exe"
WIN7_SECOND = "\\??\\D:\\setup.exe"


class TestWindows7:
    @pytest.mark.parametrize("bits, entry_size", [(32, 32), (64, 48)])
    def test_entries_of_both_sizes(self, bits, entry_size):
        value = table_value(
            0xBADC0FEE, [(WIN7_FIRST, FT_A, 0x2, 0x100), (WIN7_SECOND, FT_B, 0x0, 0x0)],
            bits=bits, win7=True,
        )

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert (result.layout, result.bits) == (LAYOUT_WIN7, bits)
        assert result.layout_text == f"Windows 7 / Server 2008 R2 ({bits} bit)"
        # The path is kept as stored, with its prefix
        assert as_tuples(result) == [(0, WIN7_FIRST, FT_A), (1, WIN7_SECOND, FT_B)]
        assert [entry.offset for entry in result.entries] == [128, 128 + entry_size]
        assert [entry.executed_flag for entry in result.entries] == [True, False]
        assert [entry.shim_flags for entry in result.entries] == [0x100, 0x0]
        assert [entry.file_size for entry in result.entries] == [None, None]
        assert [entry.checksum_ok for entry in result.entries] == [None, None]

    @pytest.mark.parametrize("bits", [32, 64])
    def test_regipy_reads_the_same(self, bits):
        value = table_value(
            0xBADC0FEE, [(WIN7_FIRST, FT_A, 0x2, 0x0), (WIN7_SECOND, FT_B, 0x0, 0x0)],
            bits=bits, win7=True,
        )

        theirs = regipy_entries(value)
        ours = parse_appcompatcache(value).entries

        assert [entry.path for entry in ours] == [path for path, _time in theirs]
        assert all(same_second(e.filetime, t) for e, (_p, t) in zip(ours, theirs))

    def test_cache_without_entries(self):
        value = table_value(0xBADC0FEE, [], bits=64, win7=True)

        result = parse_appcompatcache(value)

        assert (result.layout, result.bits, result.entries, result.problems) == (
            LAYOUT_WIN7, None, [], [],
        )

    def test_more_entries_counted_than_the_value_holds(self):
        value = table_value(0xBADC0FEE, [(WIN7_FIRST, FT_A, 0, 0)], bits=64, win7=True, count=4000)

        result = parse_appcompatcache(value)

        # The first entry no longer reads as an entry: its path would lie
        # inside a table of 4000 entries
        assert result.entries == []
        assert result.problems == [
            "the first of the 4000 entries reads neither as a 32-bit nor as a 64-bit "
            "entry; no entry was read"
        ]

    def test_path_past_the_end_of_the_value(self):
        value = bytearray(table_value(
            0xBADC0FEE, [(WIN7_FIRST, FT_A, 0, 0), (WIN7_SECOND, FT_B, 0, 0)],
            bits=64, win7=True,
        ))
        # The path offset of the second entry (8 bytes at offset 8 of it)
        struct.pack_into("<Q", value, 128 + 48 + 8, len(value) + 100)

        result = parse_appcompatcache(bytes(value))

        assert as_tuples(result) == [(0, WIN7_FIRST, FT_A)]
        (problem,) = result.problems
        assert problem.startswith("the path of entry 1 (offset ")
        assert problem.endswith("the entry was not read")

    def test_header_cut_short(self):
        value = table_value(0xBADC0FEE, [(WIN7_FIRST, FT_A, 0, 0)], bits=64, win7=True)[:100]

        result = parse_appcompatcache(value)

        assert result.entries == []
        assert result.problems == [
            "the value has 100 bytes, fewer than the header of 128; none of the 1 "
            "entries was read"
        ]


# ---------------------------------------------------------------------------
# Server 2003, Vista, Server 2008
# ---------------------------------------------------------------------------

class TestServer2003AndVista:
    @pytest.mark.parametrize("bits, entry_size", [(32, 24), (64, 32)])
    def test_flags_when_no_entry_has_more_than_3(self, bits, entry_size):
        """Vista and Server 2008: insertion flags and shim flags."""
        value = table_value(
            0xBADC0FFE, [(WIN7_FIRST, FT_A, 0x2, 0x1), (WIN7_SECOND, FT_B, 0x1, 0x0)],
            bits=bits, win7=False,
        )

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert (result.layout, result.bits) == (LAYOUT_2003_VISTA, bits)
        assert as_tuples(result) == [(0, WIN7_FIRST, FT_A), (1, WIN7_SECOND, FT_B)]
        assert [entry.offset for entry in result.entries] == [8, 8 + entry_size]
        assert [entry.insert_flags for entry in result.entries] == [0x2, 0x1]
        assert [entry.executed_flag for entry in result.entries] == [True, False]
        assert [entry.file_size for entry in result.entries] == [None, None]

    @pytest.mark.parametrize("bits", [32, 64])
    def test_file_sizes_when_an_entry_has_more_than_3(self, bits):
        """Server 2003: the same 8 bytes are the file size."""
        value = table_value(
            0xBADC0FFE, [(WIN7_FIRST, FT_A, 179712, 0), (WIN7_SECOND, FT_B, 2, 1)],
            bits=bits, win7=False,
        )

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert [entry.file_size for entry in result.entries] == [179712, 2 + (1 << 32)]
        assert [entry.insert_flags for entry in result.entries] == [None, None]
        assert [entry.executed_flag for entry in result.entries] == [None, None]


# ---------------------------------------------------------------------------
# Windows XP
# ---------------------------------------------------------------------------

XP_A = "C:\\WINDOWS\\system32\\calc.exe"
XP_B = "C:\\Documents and Settings\\Example\\tool.exe"
XP_C = "D:\\setup.exe"


class TestWindowsXP:
    def test_entries_in_the_order_of_the_lru_array(self):
        value = xp_value(
            [(XP_A, FT_B, 114688, FT_A), (XP_B, FT_A, 2048, FT_B), (XP_C, FT_A, 7, 0)],
            lru=[2, 0, 1],
        )

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert (result.layout, result.bits) == (LAYOUT_XP, 32)
        assert result.layout_text == "Windows XP (32 bit)"
        assert as_tuples(result) == [(0, XP_C, FT_A), (1, XP_A, FT_B), (2, XP_B, FT_A)]
        assert [entry.slot for entry in result.entries] == [2, 0, 1]
        assert [entry.file_size for entry in result.entries] == [7, 114688, 2048]
        assert [entry.update_filetime for entry in result.entries] == [0, FT_A, FT_B]
        assert [entry.offset for entry in result.entries] == [400 + 2 * 552, 400, 400 + 552]
        assert [entry.executed_flag for entry in result.entries] == [None, None, None]

    def test_path_ends_at_its_end_character(self):
        """The rest of the 528 bytes holds what an older path left."""
        result = parse_appcompatcache(xp_value([(XP_A, FT_B, 1, FT_A)]))

        assert [entry.path for entry in result.entries] == [XP_A]

    def test_slot_the_array_does_not_name_is_read_after_the_others(self):
        value = xp_value([(XP_A, FT_B, 1, FT_A), (XP_B, FT_A, 2, FT_B)], lru=[1])

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert [(entry.position, entry.slot, entry.path) for entry in result.entries] == [
            (0, 1, XP_B), (1, 0, XP_A),
        ]

    def test_slot_named_twice_and_slot_that_is_not_there(self):
        value = xp_value([(XP_A, FT_B, 1, FT_A), (XP_B, FT_A, 2, FT_B)], lru=[1, 1, 9, 0])

        result = parse_appcompatcache(value)

        assert [(entry.slot, entry.path) for entry in result.entries] == [(1, XP_B), (0, XP_A)]
        assert result.problems == [
            "slot 1 is in the LRU array more than once; it was read once",
            "entry 2 of the LRU array names slot 9, which the value does not have; "
            "no entry was read for it",
        ]

    def test_more_slots_counted_than_the_value_holds(self):
        value = xp_value([(XP_A, FT_B, 1, FT_A)], slot_count=5, lru=[0])

        result = parse_appcompatcache(value)

        assert [entry.path for entry in result.entries] == [XP_A]
        assert result.problems == [
            "the header counts 5 entries and the value has room for 1; the others "
            "were not read"
        ]

    def test_empty_slot_gives_no_entry(self):
        value = xp_value([("", 0, 0, 0), (XP_B, FT_A, 2, FT_B)])

        result = parse_appcompatcache(value)

        assert result.problems == []
        assert [(entry.position, entry.slot, entry.path) for entry in result.entries] == [
            (0, 1, XP_B),
        ]

    def test_slot_without_a_path_that_holds_a_size_is_kept(self):
        value = xp_value([("", 0, 4096, 0), (XP_B, FT_A, 2, FT_B)])

        result = parse_appcompatcache(value)

        assert [(entry.slot, entry.path, entry.file_size) for entry in result.entries] == [
            (0, "", 4096), (1, XP_B, 2),
        ]

    def test_header_cut_short(self):
        result = parse_appcompatcache(xp_value([(XP_A, FT_B, 1, FT_A)])[:200])

        assert result.entries == []
        assert result.problems == [
            "the value has 200 bytes, fewer than the header of 400; no entry was read"
        ]

    def test_regipy_reads_the_same_paths_and_times(self):
        value = xp_value([(XP_A, FT_B, 114688, FT_A), (XP_B, FT_A, 2048, FT_B)])

        from regipy.plugins.system.external.ShimCacheParser import get_shimcache_entries

        theirs = [
            (entry["path"], entry["last_mod_time"], entry["exec_time"], entry["file_size"])
            for entry in get_shimcache_entries(value, as_json=False)
        ]
        ours = parse_appcompatcache(value).entries

        assert [(e.path, e.file_size) for e in ours] == [(p, size) for p, _m, _u, size in theirs]
        assert all(same_second(e.filetime, m) for e, (_p, m, _u, _s) in zip(ours, theirs))
        assert all(same_second(e.update_filetime, u) for e, (_p, _m, u, _s) in zip(ours, theirs))


# ---------------------------------------------------------------------------
# No known layout
# ---------------------------------------------------------------------------

class TestUnknown:
    @pytest.mark.parametrize("value", [b"", b"\x34", b"\x34\x00\x00"])
    def test_fewer_bytes_than_a_signature(self, value):
        result = parse_appcompatcache(value)

        assert (result.layout, result.entries) == (None, [])
        assert result.problems == [
            f"the value has {len(value)} bytes, fewer than a signature"
        ]

    def test_bytes_of_no_layout(self):
        result = parse_appcompatcache(bytes(range(1, 65)))

        assert (result.layout, result.layout_text, result.entries) == (None, None, [])
        assert result.problems == [
            "the layout is not known (the value has 64 bytes and starts with "
            "0102030405060708); no entry was read"
        ]

    def test_header_size_without_the_entry_signature(self):
        value = bytearray(tagged_value(0x34, [tagged_entry(WIN10, TOOL, FT_A, win10=True)]))
        value[0x34:0x38] = b"xxxx"

        result = parse_appcompatcache(bytes(value))

        assert (result.layout, result.entries) == (None, [])
        assert len(result.problems) == 1

    @pytest.mark.parametrize("length", range(0, 140, 7))
    def test_any_start_of_a_value_is_read_without_an_error(self, length):
        """A value cut at any length gives entries or reports, never an
        exception."""
        for whole in (
            tagged_value(0x34, [tagged_entry(WIN10, TOOL, FT_A, win10=True)]),
            tagged_value(128, [tagged_entry(WIN80, TOOL, FT_A, win10=False)]),
            table_value(0xBADC0FEE, [(WIN7_FIRST, FT_A, 0, 0)], bits=64, win7=True),
            table_value(0xBADC0FFE, [(WIN7_FIRST, FT_A, 0, 0)], bits=32, win7=False),
            xp_value([(XP_A, FT_B, 1, FT_A)]),
        ):
            result = parse_appcompatcache(whole[:length])
            assert isinstance(result.entries, list)
