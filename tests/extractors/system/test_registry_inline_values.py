"""Data of at most 4 bytes that the hive keeps in the value record (#244).

A hive keeps value data of at most 4 bytes in the value record itself.
regipy 5.2.0 hands such data of the types ``REG_SZ``, ``REG_EXPAND_SZ``,
``REG_BINARY`` and ``REG_NONE`` over as the number made of those 4 bytes.
Registry Reader reads the data from the 4 bytes: a text up to its
terminator, binary data as hex; a ``REG_DWORD`` stays its number. The tests
read ``tests/fixtures/registry_bam_dam/registry_inline.hive``, built with
hivex by ``make_fixture.py`` and ``fill_inline_hive.pl`` (everything in it
is made up); nothing of regipy is mocked, except where a test says so.
"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from regipy.registry import RegistryHive

from extractors.system.registry.parser import (
    _get_key_robust,
    _NamedValues,
    _value_data,
    process_hive_file,
)
from extractors.system.registry.rules import (
    SYSTEM_INFO_SOFTWARE,
    USER_ACTIVITY,
    target_to_dict,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam"
INLINE_HIVE = FIXTURES / "registry_inline.hive"

# The made-up contents of the hive (fill_inline_hive.pl)
CURRENT_VERSION = "Microsoft\\Windows NT\\CurrentVersion"
RUN_ONCE = "Microsoft\\Windows\\CurrentVersion\\RunOnce"
UNINSTALL_TOOL = "Microsoft\\Windows\\CurrentVersion\\Uninstall\\MadeUpTool"
TYPED = "Software\\Microsoft\\Internet Explorer\\TypedURLs"
IE_MAIN = "Software\\Microsoft\\Internet Explorer\\Main"


def extra_of(finding) -> dict:
    return json.loads(finding.extra_json)


def rows_of(target: dict) -> dict:
    """The rows of ``target`` (a rule dict) by path; nothing may be reported."""
    problems: list = []
    findings = process_hive_file(INLINE_HIVE, target, problems=problems)
    assert problems == []
    rows: dict = {}
    for finding in findings:
        assert finding.path not in rows, finding.path
        rows[finding.path] = finding
    return rows


def below(rows: dict, path: str) -> dict:
    return {p[len(path) + 1:]: f for p, f in rows.items() if p.startswith(path + "\\")}


def test_fixture_is_a_small_regf_file():
    data = INLINE_HIVE.read_bytes()
    assert data[:4] == b"regf"
    assert len(data) <= 64 * 1024


def test_regipy_hands_the_data_over_as_a_number():
    """The cause (regipy 5.2.0): data of at most 4 bytes of a text or binary
    type arrives as the number made of the 4 bytes of the value record."""
    hive = RegistryHive(str(INLINE_HIVE))
    values = {
        v.name: v.value
        for v in _get_key_robust(hive, RUN_ONCE).iter_values(trim_values=False)
    }

    assert values["empty_sz"] == 0
    assert values["one_char_sz"] == ord("1")
    assert values["binary_four"] == 26
    assert values["text_long"] == "C:\\Tools\\tool.exe"
    assert _get_key_robust(hive, CURRENT_VERSION).get_value("CurrentBuild") == ord("7")


class TestNamedValues:
    """The values of a rule's ``values`` (looked up by name)."""

    @pytest.fixture(scope="class")
    def rows(self):
        return below(rows_of(target_to_dict(SYSTEM_INFO_SOFTWARE)), CURRENT_VERSION)

    def test_an_empty_text_gives_an_empty_value(self, rows):
        row = rows["ProductName"]
        assert row.value == ""
        extra = extra_of(row)
        assert extra["raw_value"] == ""
        assert extra["data_inline"] is True
        assert extra["data_inline_hex"] == "00000000"

    @pytest.mark.parametrize("name, text, hex_", [
        ("CurrentBuild", "7", "37000000"),
        ("RegisteredOwner", "Q", "51000000"),  # REG_EXPAND_SZ
    ])
    def test_a_text_of_one_character_gives_that_character(self, rows, name, text, hex_):
        row = rows[name]
        assert row.value == text
        extra = extra_of(row)
        assert extra["raw_value"] == text
        assert extra["data_inline"] is True
        assert extra["data_inline_hex"] == hex_

    def test_a_dword_keeps_its_number(self, rows):
        row = rows["InstallDate"]  # unix_timestamp: the number read as a time
        assert row.value == "2023-04-25 16:46:38"
        extra = extra_of(row)
        assert extra["raw_value"] == 1682441198
        assert "data_inline" not in extra

    def test_a_longer_text_is_read_as_before(self, rows):
        row = rows["DisplayVersion"]
        assert row.value == "23H2"
        assert "data_inline" not in extra_of(row)

    @pytest.mark.parametrize("name, hex_", [
        ("Start Page", "1a000000"),  # REG_BINARY of 2 bytes: the 4 bytes as hex
        ("Search Page", "01020304"),  # REG_NONE of 4 bytes
    ])
    def test_binary_data_gives_its_hex(self, name, hex_):
        row = below(rows_of(target_to_dict(USER_ACTIVITY)), IE_MAIN)[name]
        assert row.value == hex_
        extra = extra_of(row)
        assert extra["raw_value"] == hex_
        assert extra["data_inline"] is True
        assert extra["data_inline_hex"] == hex_

    @pytest.mark.parametrize("regex, matches", [
        ("^7$", True),  # the text read
        ("^55$", False),  # the number regipy hands over
    ])
    def test_a_regex_is_matched_against_the_text_read(self, regex, matches):
        target = {
            "name": "test_regex",
            "actions": [{
                "type": "registry_reader",
                "provenance": "registry_test",
                "keys": [{
                    "path": CURRENT_VERSION,
                    "values": [{
                        "name": "CurrentBuild",
                        "indicator": "system:os_build",
                        "regex": regex,
                    }],
                }],
            }],
        }
        rows = below(rows_of(target), CURRENT_VERSION)
        assert ("CurrentBuild" in rows) is matches
        if matches:
            assert rows["CurrentBuild"].value == "7"


class TestAllValues:
    """A key read with ``extract_all_values`` (RunOnce of the SOFTWARE rules)."""

    @pytest.fixture(scope="class")
    def rows(self):
        return below(rows_of(target_to_dict(SYSTEM_INFO_SOFTWARE)), RUN_ONCE)

    @pytest.mark.parametrize("name, value, hex_", [
        ("empty_sz", "", "00000000"),
        ("zero_length_sz", "", "00000000"),
        ("one_char_sz", "1", "31000000"),
        ("one_char_expand_sz", "C", "43000000"),
        ("two_chars_no_terminator", "AB", "41004200"),
        # Not valid UTF-16: U+FFFD, the bytes are kept
        ("lone_surrogate_sz", "\ufffd", "00d80000"),
        # Binary: the hex of the 4 bytes (how many are data is not known)
        ("binary_two", "01020000", "01020000"),
        ("binary_four", "1a000000", "1a000000"),
        ("binary_empty", "00000000", "00000000"),
        ("none_four", "deadbeef", "deadbeef"),
    ])
    def test_data_kept_in_the_value_record_is_read_from_its_4_bytes(
        self, rows, name, value, hex_,
    ):
        row = rows[name]
        assert row.value == value
        extra = extra_of(row)
        assert extra["raw_value"] == value
        assert extra["data_inline"] is True
        assert extra["data_inline_hex"] == hex_

    def test_a_dword_keeps_its_number(self, rows):
        row = rows["dword"]
        assert row.value == "55"
        extra = extra_of(row)
        assert extra["raw_value"] == 55
        assert "data_inline" not in extra

    def test_a_longer_text_is_read_as_before(self, rows):
        row = rows["text_long"]
        assert row.value == "C:\\Tools\\tool.exe"
        assert "data_inline" not in extra_of(row)


class TestSoftwareEntry:
    """The Uninstall key of an installed program."""

    @pytest.fixture(scope="class")
    def extra(self):
        rows = rows_of(target_to_dict(SYSTEM_INFO_SOFTWARE))
        row = rows[UNINSTALL_TOOL]
        assert row.value == "Made-up Tool"
        return extra_of(row)

    def test_empty_texts_give_empty_fields(self, extra):
        assert extra["install_location"] == ""
        assert extra["comments"] == ""  # REG_EXPAND_SZ

    def test_a_text_of_one_character_gives_that_character(self, extra):
        assert extra["version"] == "1"

    def test_binary_data_gives_its_hex(self, extra):
        assert extra["url"] == "01020300"

    def test_a_dword_keeps_its_number(self, extra):
        assert extra["size_kb"] == 42

    def test_longer_texts_are_read_as_before(self, extra):
        assert extra["name"] == "Made-up Tool"
        assert extra["publisher"] == "Example Publisher"
        assert extra["install_date"] == "20240728"
        assert extra["install_date_formatted"] == "2024-07-28"

    def test_the_4_bytes_are_kept_per_value(self, extra):
        assert extra["data_inline_values"] == {
            "DisplayVersion": "31000000",
            "InstallLocation": "00000000",
            "Comments": "00000000",
            "URLInfoAbout": "01020300",
        }


UNINSTALL = "Microsoft\\Windows\\CurrentVersion\\Uninstall"


def test_a_binary_estimated_size_is_kept_as_read_not_as_a_size():
    """``size_kb`` is read as a number by the Installed Software tab, its
    dialog and the report; binary data (hex since #244) is not a size."""
    rows = rows_of(target_to_dict(SYSTEM_INFO_SOFTWARE))
    extra = extra_of(rows[f"{UNINSTALL}\\MadeUpBinarySize"])

    assert "size_kb" not in extra
    assert extra["estimated_size_raw"] == "1a000000"
    assert extra["data_inline_values"] == {"EstimatedSize": "1a000000"}


def test_an_uninstall_key_with_an_empty_display_name_gives_no_row():
    """As a key without DisplayName; before #244 the empty text was read as
    ``0`` and gave a row named "0"."""
    rows = rows_of(target_to_dict(SYSTEM_INFO_SOFTWARE))

    assert f"{UNINSTALL}\\MadeUpEmptyName" not in rows
    assert {path for path in rows if path.startswith(UNINSTALL + "\\")} == {
        f"{UNINSTALL}\\MadeUpTool", f"{UNINSTALL}\\MadeUpBinarySize",
    }


@pytest.mark.parametrize("data, expected", [
    (42, {"size_kb": 42}),
    ("1234", {"size_kb": "1234"}),  # a text of digits, as before
    ("²", {"estimated_size_raw": "²"}),  # a digit int() does not take
    (b"\x01\x02", {"estimated_size_raw": "0102"}),
])
def test_estimated_size(data, expected):
    from extractors.system.registry.parser import _process_software_entry

    key = MagicMock()
    key.header.last_modified = "2024-01-01 00:00:00"
    key.get_value.side_effect = {"DisplayName": "Tool", "EstimatedSize": data}.get
    key.iter_values.side_effect = lambda **kwargs: iter([])
    findings: list = []

    _process_software_entry(key, {}, {"name": "t"}, {}, "SOFTWARE", findings, "Uninstall\\Tool")

    extra = extra_of(findings[0])
    assert {k: extra[k] for k in ("size_kb", "estimated_size_raw") if k in extra} == expected


def test_typed_urls_read_a_url_of_one_character_from_the_value_record():
    rows = below(rows_of(target_to_dict(USER_ACTIVITY)), TYPED)

    assert rows["url1"].value == "a"
    extra = extra_of(rows["url1"])
    assert extra["url"] == "a"
    assert extra["data_inline"] is True
    assert extra["data_inline_hex"] == "61000000"
    assert rows["url2"].value == "http://example.com/"
    assert "data_inline" not in extra_of(rows["url2"])


class TestValueData:
    @pytest.mark.parametrize("value_type, number, expected", [
        ("REG_SZ", 0, ""),
        ("REG_SZ", 0x00000031, "1"),
        ("REG_EXPAND", 0x00000043, "C"),  # regipy's name of a type it reads as text
        ("REG_SZ", 0x00420041, "AB"),
        ("REG_BINARY", 0x0201, "01020000"),
        ("REG_NONE", 0xEFBEADDE, "deadbeef"),
    ])
    def test_a_number_of_a_text_or_binary_type_is_read_from_its_4_bytes(
        self, value_type, number, expected,
    ):
        data, inline = _value_data(SimpleNamespace(value=number, value_type=value_type))
        assert data == expected
        assert inline == number.to_bytes(4, "little")

    @pytest.mark.parametrize("value_type, data", [
        ("REG_DWORD", 55),
        ("REG_QWORD", 2**40),
        ("REG_SZ", "text"),
        ("REG_BINARY", b"\x01\x02\x03\x04\x05"),
        ("REG_MULTI_SZ", ["a", "b"]),
    ])
    def test_any_other_value_is_handed_on_as_it_is(self, value_type, data):
        assert _value_data(SimpleNamespace(value=data, value_type=value_type)) == (data, None)


class TestNamedValuesRead:
    def test_a_number_whose_value_is_not_found_again_stays_the_number(self):
        key = MagicMock()
        key.get_value.return_value = 49
        key.iter_values.return_value = iter([])

        assert _NamedValues(key, "Key X", []).read("DisplayVersion") == (49, None)

    def test_a_number_whose_type_cannot_be_read_stays_the_number(self):
        key = MagicMock()
        key.get_value.return_value = 49
        key.iter_values.side_effect = ValueError("bad value list")
        problems: list = []

        assert _NamedValues(key, "Key X", problems).read("DisplayVersion") == (49, None)
        assert problems == []

    def test_the_first_value_of_the_name_gives_the_type(self):
        """As ``get_value``: the first value of that name, case-sensitive."""
        values = [
            SimpleNamespace(name="displayversion", value=50, value_type="REG_DWORD"),
            SimpleNamespace(name="DisplayVersion", value=49, value_type="REG_SZ"),
            SimpleNamespace(name="DisplayVersion", value=49, value_type="REG_DWORD"),
        ]
        key = MagicMock()
        key.get_value.return_value = 49
        key.iter_values.side_effect = lambda **kwargs: iter(values)

        assert _NamedValues(key, "Key X", []).read("DisplayVersion") == ("1", b"1\x00\x00\x00")
