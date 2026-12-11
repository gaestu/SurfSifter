"""Registry Reader: names of keys and values with letters above U+007F (#213).

The tests read ``tests/fixtures/registry_bam_dam/registry_names.hive``, a small
made-up hive (made by ``make_fixture.py`` and ``fill_names_hive.pl`` there),
with the real regipy through ``process_hive_file`` and the rules of
``rules.py``. The hive holds the paths of the SOFTWARE, NTUSER, SAM and
SYSTEM rules side by side; each rule is handed to the parser with it.

hivex stores a name whose characters are all at most U+00FF in the 1-byte
form of the hive (Latin-1), any other name as UTF-16. Two UTF-16 names of the
hive cannot be decoded (``make_fixture.py`` puts a lone surrogate into them).
"""
from __future__ import annotations

import dataclasses
import functools
import io
import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from regipy.registry import NKRecord, RegistryHive

from extractors.system.registry import ingestion, names
from extractors.system.registry.names import iter_named_values, key_name
from extractors.system.registry.parser import (
    HiveProblem,
    _get_key_robust,
    _process_recent_docs_extension,
    _process_word_wheel_query,
    _resolve_wildcard_path,
    process_hive_file,
)
from extractors.system.registry.rules import (
    ACTIVITY_MODERATOR,
    SAM_USER_ACCOUNTS,
    SYSTEM_INFO_SOFTWARE,
    USER_ACTIVITY,
    target_to_dict,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam"
NAMES_HIVE = FIXTURES / "registry_names.hive"
BAM_DAM_HIVE = FIXTURES / "bam_dam_SYSTEM.hive"

# The made-up contents of the hive (fill_names_hive.pl)
SID = "S-1-5-21-2000000001-2000000002-2000000003"
USERS = "ControlSet001\\Services\\bam\\State\\UserSettings"
BAM_1001 = f"{USERS}\\{SID}-1001-äöüé"
BAM_1002 = f"{USERS}\\{SID}-1002"
BAM_1003 = f"{USERS}\\{SID}-1003-X\ufffdQ"  # a key name that cannot be decoded
VOLUME = "\\Device\\HarddiskVolume3"
UA_COUNT = (
    "Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\UserAssist"
    "\\{CEBFF5CD-ÄÖÜÉ-0000-0000-000000000001}\\Count"
)
RECENT = "Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\RecentDocs"

# The value names of BAM_1002, as read here and as regipy gives them
NAMES_1002 = [
    f"{VOLUME}\\Users\\Ünal\\ä.exe",
    f"{VOLUME}\\Users\\Пётр\\x.exe",
    f"{VOLUME}\\Users\\X\ufffdQ\\broken.exe",
    f"{VOLUME}\\Users\\stored-\ufffd\\x.exe",
    f"{VOLUME}\\Users\\Öznur\\after.exe",
]
REGIPY_1002 = [
    f"{VOLUME}\\Users\\\ufffdnal\\\ufffd.exe",
    f"{VOLUME}\\Users\\Пётр\\x.exe",
    f"{VOLUME}\\Users\\X\ufffdQ\\broken.exe",
    f"{VOLUME}\\Users\\stored-\ufffd\\x.exe",
    f"{VOLUME}\\Users\\\ufffdznur\\after.exe",
]


def extra_of(finding) -> dict:
    return json.loads(finding.extra_json)


def findings_of(target, hive: Path = NAMES_HIVE) -> list:
    problems: list = []
    findings = process_hive_file(hive, target if isinstance(target, dict) else target_to_dict(target),
                                 problems=problems)
    assert problems == []
    return findings


def by_path(findings) -> dict:
    rows: dict = {}
    for finding in findings:
        assert finding.path not in rows, finding.path
        rows[finding.path] = finding
    return rows


def made_up_target(path: str, **key_def) -> dict:
    """A target with one key of the reader, for paths no rule has."""
    return {
        "name": "made_up",
        "actions": [{
            "type": "registry_reader",
            "provenance": "registry_test",
            "keys": [{"path": path, "indicator": "test:made_up", **key_def}],
        }],
    }


def walk(hive: RegistryHive):
    """Every key of a hive below the root."""
    stack = [hive.root]
    while stack:
        key = stack.pop()
        if key.subkey_count:
            for subkey in key.iter_subkeys():
                yield subkey
                stack.append(subkey)


def one_byte_flags(key) -> list:
    """For each value record of ``key``, read here with regipy's structures:
    whether its name has the flag of the 1-byte form. Neither fixture has a
    record that regipy skips (type 0x200000) or cannot read."""
    from construct import Int32ul
    from regipy.structs import REGF_HEADER_SIZE, VALUE_KEY

    stream = key._stream
    position = stream.tell()
    try:
        stream.seek(REGF_HEADER_SIZE + 4 + key.header.values_list_offset)
        offsets = [Int32ul.parse_stream(stream) for _ in range(key.values_count)]
        flags = []
        for offset in offsets:
            stream.seek(REGF_HEADER_SIZE + 4 + offset)
            vk = VALUE_KEY.parse_stream(stream)
            assert int(vk.data_type) != 0x200000
            flags.append(vk.name_size > 0 and bool(vk.flags.VALUE_COMP_NAME))
        return flags
    finally:
        stream.seek(position)


def test_fixture_is_a_small_regf_file():
    assert NAMES_HIVE.stat().st_size < 100_000
    assert NAMES_HIVE.read_bytes()[:4] == b"regf"


# ---------------------------------------------------------------------------
# The names read from the records
# ---------------------------------------------------------------------------

class TestNames:
    @pytest.mark.parametrize("hive_file", [NAMES_HIVE, BAM_DAM_HIVE])
    def test_a_name_of_ascii_letters_is_regipys_own(self, hive_file):
        """Every key and value name of both fixtures that regipy reads without
        U+FFFD comes out the same. A name that regipy gives with U+FFFD comes
        out without U+FFFD and equal to regipy's at every other position when
        it is stored in the 1-byte form, and as regipy gives it otherwise."""
        hive = RegistryHive(str(hive_file))
        counts = {"same": 0, "one_byte_repaired": 0, "utf16_kept": 0}

        def check(regipy_name: str, name: str, one_byte: bool) -> None:
            if "\ufffd" not in regipy_name:
                assert name == regipy_name
                counts["same"] += 1
            elif one_byte:
                assert "\ufffd" not in name
                assert len(name) == len(regipy_name)
                assert all(r == n for r, n in zip(regipy_name, name) if r != "\ufffd")
                counts["one_byte_repaired"] += 1
            else:
                assert name == regipy_name
                counts["utf16_kept"] += 1

        for key in walk(hive):
            check(key.name, key_name(key), bool(key.header.flags.KEY_COMP_NAME))
            if key.values_count:
                flags = one_byte_flags(key)
                pairs = list(iter_named_values(key, trim_values=False))
                assert len(pairs) == len(flags)
                for (value, name), one_byte in zip(pairs, flags):
                    check(value.name, name, one_byte)

        assert counts["same"] > 20
        assert counts["one_byte_repaired"] > 0
        if hive_file == NAMES_HIVE:
            assert counts["utf16_kept"] > 0

    def test_one_byte_names_are_read_as_latin1(self):
        hive = RegistryHive(str(NAMES_HIVE))
        key = _get_key_robust(hive, "Microsoft\\Windows\\CurrentVersion\\Run")

        got = [name for _, name in iter_named_values(key)]

        # 0x80, 0x9F, 0xA0, 0xFF become U+0080, U+009F, U+00A0, U+00FF
        assert got == ["Größe-Prüfer", "ascii-tool", "c1-\u0080\u009f\u00a0\u00ff", "Пётр-tool"]
        assert [v.name for v in key.iter_values()][0] == "Gr\ufffd\ufffde-Pr\ufffdfer"

    def test_key_names_are_read_as_latin1(self):
        hive = RegistryHive(str(NAMES_HIVE))
        key = _get_key_robust(hive, "SAM\\Domains\\Account\\Users\\Names")

        assert sorted(key_name(k) for k in key.iter_subkeys()) == [
            "Administrator", "Jörg-Müller-ä-é", "Пётр",
        ]

    def test_an_object_without_records_gives_its_own_names(self):
        value = SimpleNamespace(name="J\ufffdrg", value=b"", value_type="REG_BINARY")
        key = SimpleNamespace(name="K\ufffd", iter_values=lambda **kwargs: iter([value]))

        assert key_name(key) == "K\ufffd"
        assert list(iter_named_values(key)) == [(value, "J\ufffdrg")]

    @staticmethod
    def key_with(stream, header) -> tuple:
        """A key that hands over two values with regipy's names."""
        values = [
            SimpleNamespace(name="J\ufffdrg", value=b"", value_type="REG_BINARY"),
            SimpleNamespace(name="x", value=b"", value_type="REG_BINARY"),
        ]
        return SimpleNamespace(
            name="K\ufffd", header=header, _stream=stream, values_count=2,
            iter_values=lambda **kwargs: iter(values),
        ), values

    class TellRaises(io.BytesIO):
        def tell(self):
            raise OSError("no position")

    class FirstSeekRaises(io.BytesIO):
        seeks = 0

        def seek(self, *args):
            self.seeks += 1
            if self.seeks == 1:
                raise OSError("cannot seek")
            return super().seek(*args)

    class RaisingHeader:
        def __getattr__(self, name):
            raise RuntimeError("header cannot be read")

    @pytest.mark.parametrize("stream, header", [
        (object(), SimpleNamespace(values_list_offset=0)),  # no tell, no seek
        (TellRaises(bytes(64)), SimpleNamespace(values_list_offset=0)),
        (FirstSeekRaises(bytes(64)), SimpleNamespace(values_list_offset=0)),
        (io.BytesIO(bytes(64)), SimpleNamespace()),  # no values_list_offset
        (io.BytesIO(bytes(64)), RaisingHeader()),
    ], ids=["no_tell", "tell_raises", "first_seek_raises", "no_list_offset", "header_raises"])
    def test_a_key_that_cannot_be_read_here_gives_regipys_names(self, stream, header):
        key, values = self.key_with(stream, header)

        assert list(iter_named_values(key)) == [(values[0], "J\ufffdrg"), (values[1], "x")]
        assert key_name(key) == "K\ufffd"

    def test_a_position_that_cannot_be_put_back_is_raised(self):
        """The read fails and the position cannot be put back: regipy would
        go on reading from another place, so this is not taken for a name
        that cannot be read."""
        class SeekRaises(io.BytesIO):
            def seek(self, *args):
                raise OSError("cannot seek")

        key, _ = self.key_with(SeekRaises(bytes(64)), SimpleNamespace(values_list_offset=0))

        with pytest.raises(OSError, match="cannot seek"):
            list(iter_named_values(key))

    def test_reading_a_record_restores_the_stream(self):
        hive = RegistryHive(str(NAMES_HIVE))
        key = _get_key_robust(hive, BAM_1002)
        reader = names._record_reader(key)
        key._stream.seek(123)

        record = reader.next_record()

        assert record.name == f"{VOLUME}\\Users\\Ünal\\ä.exe"
        assert key._stream.tell() == 123

    def test_reading_a_record_restores_the_stream_when_it_raises(self, monkeypatch):
        class Raising:
            def parse_stream(self, stream):
                raise RuntimeError("broken")

        hive = RegistryHive(str(NAMES_HIVE))
        key = _get_key_robust(hive, BAM_1002)
        reader = names._record_reader(key)
        key._stream.seek(123)
        monkeypatch.setattr("regipy.structs.VALUE_KEY", Raising())

        assert reader.next_record() is None
        assert key._stream.tell() == 123

    @pytest.mark.parametrize("raise_at", [None, 0, 2])
    def test_regipy_goes_on_from_where_it_left_the_stream(self, monkeypatch, raise_at):
        """Each time control goes back to regipy's generator, the stream is
        where regipy left it, also after a read here that raised."""
        from regipy import structs

        parse = structs.VALUE_KEY.parse_stream
        calls = {"n": 0}

        class RaisingAt:
            def parse_stream(self, stream):
                calls["n"] += 1
                if calls["n"] - 1 == raise_at:
                    stream.read(7)  # moves the stream, then fails
                    raise RuntimeError("broken")
                return parse(stream)

        monkeypatch.setattr("regipy.structs.VALUE_KEY", RaisingAt())
        hive = RegistryHive(str(NAMES_HIVE))
        key = _get_key_robust(hive, BAM_1002)
        stream = key._stream

        def watched(**kwargs):
            for value in NKRecord.iter_values(key, **kwargs):
                left_at = stream.tell()
                yield value
                assert stream.tell() == left_at

        key.iter_values = watched
        got = [name for _, name in iter_named_values(key, trim_values=False)]

        # From the read that raised on, regipy's names
        paired = {None: 5, 0: 0, 2: 2}[raise_at]
        assert got == NAMES_1002[:paired] + REGIPY_1002[paired:]



# ---------------------------------------------------------------------------
# Every handler and rule, on the hive read with the real regipy
# ---------------------------------------------------------------------------

class TestUserAssist:
    @pytest.fixture(scope="class")
    def rows(self):
        return by_path(f for f in findings_of(USER_ACTIVITY) if f.name == "execution:user_assist")

    def test_name_with_letters(self, rows):
        finding = rows[f"{UA_COUNT}\\P:\\Hfref\\Wöet\\Oüpure\\Äetre-ä-é.rkr"]
        extra = extra_of(finding)

        assert extra["decoded_path"] == "C:\\Users\\Jörg\\Bücher\\Ärger-ä-é.exe"
        assert extra["rot13_name"] == "P:\\Hfref\\Wöet\\Oüpure\\Äetre-ä-é.rkr"
        assert extra["run_count"] == 5
        assert extra["focus_time_ms"] == 1000
        assert finding.value.startswith("C:\\Users\\Jörg\\Bücher\\Ärger-ä-é.exe (last: ")

    def test_utf16_name_as_before(self, rows):
        finding = rows[f"{UA_COUNT}\\P:\\Hfref\\Пётр\\k.rkr"]

        assert extra_of(finding)["decoded_path"] == "C:\\Users\\Пётр\\x.exe"

    def test_no_replacement_character(self, rows):
        assert len(rows) == 2
        assert not [p for p in rows if "\ufffd" in p]


class TestBamDam:
    @pytest.fixture(scope="class")
    def rows(self):
        return by_path(findings_of(ACTIVITY_MODERATOR))

    def test_value_and_key_name_with_letters(self, rows):
        name = f"{VOLUME}\\Users\\Jörg\\Bücher\\Ärger-é.exe"
        finding = rows[f"{BAM_1001}\\{name}"]
        extra = extra_of(finding)

        assert extra["executable_path"] == name
        assert extra["sid"] == f"{SID}-1001-äöüé"
        assert extra["name_has_replacement_character"] is False
        assert finding.value == f"{name} (last: 2024-07-28 01:49:26)"

    def test_utf16_name_as_before(self, rows):
        name = f"{VOLUME}\\Users\\Пётр\\x.exe"
        extra = extra_of(rows[f"{BAM_1002}\\{name}"])

        assert extra["executable_path"] == name
        assert extra["name_has_replacement_character"] is False

    def test_names_that_cannot_be_read_keep_the_flag(self, rows):
        broken_value = extra_of(rows[f"{BAM_1002}\\{VOLUME}\\Users\\X\ufffdQ\\broken.exe"])
        broken_key = extra_of(rows[f"{BAM_1003}\\{VOLUME}\\Windows\\a.exe"])
        stored = extra_of(rows[f"{BAM_1002}\\{VOLUME}\\Users\\stored-\ufffd\\x.exe"])

        assert broken_value["name_has_replacement_character"] is True
        assert broken_key["name_has_replacement_character"] is True
        assert broken_key["sid"] == f"{SID}-1003-X\ufffdQ"
        # A name that holds U+FFFD as stored has it too (#19)
        assert stored["name_has_replacement_character"] is True

    def test_no_other_row_has_the_flag(self, rows):
        flagged = sorted(p for p, f in rows.items() if extra_of(f)["name_has_replacement_character"])

        assert len(rows) == 7
        assert flagged == sorted([
            f"{BAM_1002}\\{VOLUME}\\Users\\X\ufffdQ\\broken.exe",
            f"{BAM_1002}\\{VOLUME}\\Users\\stored-\ufffd\\x.exe",
            f"{BAM_1003}\\{VOLUME}\\Windows\\a.exe",
        ])


class TestLocalUsers:
    def test_key_names_with_letters(self):
        rows = by_path(findings_of(SAM_USER_ACCOUNTS))
        names_path = "SAM\\Domains\\Account\\Users\\Names"

        assert {p: f.value for p, f in rows.items()} == {
            f"{names_path}\\Jörg-Müller-ä-é": "Jörg-Müller-ä-é",
            f"{names_path}\\Пётр": "Пётр",
            f"{names_path}\\Administrator": "Administrator",
        }
        assert {f.name for f in rows.values()} == {"system:local_user"}


class TestSoftwareRules:
    @pytest.fixture(scope="class")
    def rows(self):
        return by_path(findings_of(SYSTEM_INFO_SOFTWARE))

    def test_all_values_of_a_key(self, rows):
        run = "Microsoft\\Windows\\CurrentVersion\\Run"

        assert extra_of(rows[f"{run}\\Größe-Prüfer"])["value_name"] == "Größe-Prüfer"
        assert rows[f"{run}\\Größe-Prüfer"].value == "C:\\Tools\\pruefer.exe"
        assert extra_of(rows[f"{run}\\c1-\u0080\u009f\u00a0\u00ff"])["value_name"] == "c1-\u0080\u009f\u00a0\u00ff"
        assert extra_of(rows[f"{run}\\Пётр-tool"])["value_name"] == "Пётр-tool"
        assert f"{run}\\ascii-tool" in rows

    def test_software_entry_names_its_key(self, rows):
        finding = rows["Microsoft\\Windows\\CurrentVersion\\Uninstall\\Bücher-Verwaltung-é"]
        extra = extra_of(finding)

        assert extra["registry_key"] == "Bücher-Verwaltung-é"
        assert finding.value == "Bücherverwaltung"
        assert extra["publisher"] == "Ärger & Söhne"

    def test_row_of_a_key_name(self, rows):
        finding = rows["Clients\\StartMenuInternet\\Blätterer-é.exe"]

        assert finding.value == "Blätterer-é.exe"

    def test_no_replacement_character(self, rows):
        assert not [p for p, f in rows.items() if "\ufffd" in p or "\ufffd" in f.value]


def key_handing_over_bytes(path: str):
    """The key at ``path`` of the hive, whose ``iter_values`` hands binary data
    over as bytes. The handlers of RecentDocs and WordWheelQuery call
    ``iter_values()`` without ``trim_values=False``, and regipy then hands
    binary data over as a hex string, which RecentDocs leaves out and
    WordWheelQuery stores as hex; the key's own method is bound here so that
    their rows can be made from the hive."""
    hive = RegistryHive(str(NAMES_HIVE))
    key = _get_key_robust(hive, path)
    key.iter_values = functools.partial(NKRecord.iter_values, key, trim_values=False)
    return key


def run_handler(handler, path: str) -> list:
    findings: list = []
    handler(
        key_handing_over_bytes(path), {"indicator": "test:made_up"}, {"name": "made_up"},
        {"provenance": "registry_test"}, str(NAMES_HIVE), findings, path,
    )
    return findings


class TestUserActivityRules:
    @pytest.fixture(scope="class")
    def rows(self):
        return by_path(findings_of(USER_ACTIVITY))

    def test_typed_urls_value_name(self, rows):
        typed = "Software\\Microsoft\\Internet Explorer\\TypedURLs"
        with_letter = extra_of(rows[f"{typed}\\urlä"])

        assert with_letter["value_name"] == "urlä"
        assert with_letter["url"] == "http://example.org/ä"
        assert rows[f"{typed}\\urlä"].value == "http://example.org/ä"
        assert extra_of(rows[f"{typed}\\url1"])["value_name"] == "url1"

    def test_typed_urls_names_that_differ_only_in_such_letters(self, rows, monkeypatch):
        """urlä and urlö give a row each with its own URL. With regipy's names
        both are url\ufffd, and the handler, which collects the URLs by name,
        made one row of them with the URL of the later value (#213)."""
        typed = "Software\\Microsoft\\Internet Explorer\\TypedURLs"

        assert {p: f.value for p, f in rows.items() if p.startswith(typed + "\\")} == {
            f"{typed}\\url1": "http://example.com/",
            f"{typed}\\urlä": "http://example.org/ä",
            f"{typed}\\urlö": "http://example.net/ö",
        }
        monkeypatch.setattr(names, "_record_reader", lambda key: None)
        before = by_path(findings_of(USER_ACTIVITY))
        assert {p: f.value for p, f in before.items() if p.startswith(typed + "\\")} == {
            f"{typed}\\url1": "http://example.com/",
            f"{typed}\\url\ufffd": "http://example.net/ö",
        }

    def test_recent_docs_value_name(self):
        (finding,) = run_handler(_process_recent_docs_extension, f"{RECENT}\\.jpg")
        extra = extra_of(finding)

        assert finding.path == f"{RECENT}\\.jpg\\ä0"
        assert extra["MRU_position"] == "ä0"
        assert extra["filename"] == "Bild-ö.jpg"
        assert extra["extension"] == ".jpg"

    def test_recent_docs_extension_from_a_key_name(self):
        (finding,) = run_handler(_process_recent_docs_extension, f"{RECENT}\\.jpé")

        assert extra_of(finding)["extension"] == ".jpé"
        assert extra_of(finding)["filename"] == "Bild.jpé"
        assert finding.path == f"{RECENT}\\.jpé\\0"

    def test_word_wheel_query_value_name(self, rows):
        wheel = "Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\WordWheelQuery"

        assert extra_of(rows[f"{wheel}\\ü1"])["MRU_position"] == "ü1"
        (finding,) = run_handler(_process_word_wheel_query, wheel)
        assert finding.path == f"{wheel}\\ü1"
        assert extra_of(finding)["search_term"] == "Suche nach Größe"

    def test_no_replacement_character(self, rows):
        assert not [p for p in rows if "\ufffd" in p]


# ---------------------------------------------------------------------------
# Paths through a key with such a name
# ---------------------------------------------------------------------------

class TestPaths:
    @pytest.mark.parametrize("path", ["Software\\Jörg\\Ärger", "software\\jÖRG\\äRGER"])
    def test_literal_path(self, path):
        (finding,) = findings_of(made_up_target(path, extract_all_values=True))

        assert finding.path == f"{path}\\Wert-é"

    def test_wildcard_over_such_a_key(self):
        (finding,) = findings_of(made_up_target("Software\\*\\Ärger", extract_all_values=True))

        assert finding.path == "Software\\Jörg\\Ärger\\Wert-é"

    def test_literal_and_wildcard_resolve_to_the_key(self):
        hive = RegistryHive(str(NAMES_HIVE))

        key = _get_key_robust(hive, "Software\\Jörg\\Ärger")
        resolved = _resolve_wildcard_path(hive, "Software\\*\\*")

        assert key_name(key) == "Ärger"
        assert ("Software\\Jörg\\Ärger", ) == tuple(
            p for p, _ in resolved if p.endswith("Ärger")
        )

    def test_regipy_alone_does_not_find_it(self):
        """What the own walk is for: regipy compares the names it decoded."""
        hive = RegistryHive(str(NAMES_HIVE))

        with pytest.raises(Exception):
            hive.get_key("\\Software\\Jörg\\Ärger")


# ---------------------------------------------------------------------------
# A pair that does not hold, a list that cannot be read: regipy's names
# ---------------------------------------------------------------------------


def bam_1002_names(problems=None) -> list:
    problems = [] if problems is None else problems
    findings = process_hive_file(NAMES_HIVE, target_to_dict(ACTIVITY_MODERATOR), problems=problems)
    return [
        extra_of(f)["executable_path"] for f in findings if f.path.startswith(BAM_1002 + "\\")
    ]


class TestPairsThatDoNotHold:
    def test_shifted_records_give_regipys_names(self, monkeypatch):
        read = names._read_record
        monkeypatch.setattr(names, "_read_record",
                            lambda stream, start, index: read(stream, start, index + 1))
        problems: list = []

        assert bam_1002_names(problems) == REGIPY_1002
        assert problems == []

    def test_a_name_that_pairs_but_another_type_gives_regipys_names(self, monkeypatch):
        read = names._read_record

        def other_type(stream, start, index):
            return dataclasses.replace(read(stream, start, index), regipy_type="REG_SZ")

        monkeypatch.setattr(names, "_read_record", other_type)

        assert bam_1002_names() == REGIPY_1002

    def test_after_a_pair_that_does_not_hold_no_name_is_taken(self, monkeypatch):
        """The first pair holds, the second does not: from there on regipy's
        names, also where a later record would pair again."""
        read = names._read_record

        def second_dropped(stream, start, index):
            return read(stream, start, index if index == 0 else index + 1)

        monkeypatch.setattr(names, "_read_record", second_dropped)

        assert bam_1002_names() == [NAMES_1002[0], *REGIPY_1002[1:]]

    def test_a_list_that_cannot_be_read_gives_regipys_names(self, monkeypatch):
        def raising(stream, start, index):
            raise RuntimeError("cannot read")

        monkeypatch.setattr(names, "_read_record", raising)
        problems: list = []
        rows = by_path(f for f in findings_of(ACTIVITY_MODERATOR) if f.path.startswith(BAM_1002))

        assert bam_1002_names(problems) == REGIPY_1002
        assert problems == []
        flagged = [p for p, f in rows.items() if extra_of(f)["name_has_replacement_character"]]
        assert len(flagged) == 4  # the two 1-byte names now hold U+FFFD too

    def test_a_list_that_cannot_be_read_gives_regipys_names_in_every_handler(self, monkeypatch):
        monkeypatch.setattr(names, "_record_reader", lambda key: None)

        paths = by_path(findings_of(USER_ACTIVITY))

        assert f"{UA_COUNT}\\P:\\Hfref\\W\ufffdet\\O\ufffdpure\\\ufffdetre-\ufffd-\ufffd.rkr" in paths


# ---------------------------------------------------------------------------
# The read goes in step with regipy (hives changed in the test)
# ---------------------------------------------------------------------------

def key_name_position(data: bytes, name: bytes) -> int:
    """Where the 1-byte name of a key record stands in ``data``."""
    assert data.count(name) == 1
    position = data.find(name)
    # nk record: "nk", then 74 bytes of fields up to the name
    assert data[position - 76:position - 74] == b"nk"
    return position


def counting_reads(monkeypatch) -> dict:
    """Counts the reads of a value record here, by the key's list start."""
    read = names._read_record
    counts: dict = {}

    def counted(stream, start, index):
        counts[start] = counts.get(start, 0) + 1
        return read(stream, start, index)

    monkeypatch.setattr(names, "_read_record", counted)
    return counts


def test_a_number_of_values_too_large_reads_no_more_records(tmp_path, monkeypatch):
    """values_count 0xFFFFFFFF: regipy hands over the 5 values and stops at
    the entry after the list; here no record is read beyond regipy's."""
    data = bytearray(NAMES_HIVE.read_bytes())
    position = key_name_position(data, f"{SID}-1002".encode("latin-1") + b"\x00")
    # values_count stands 40 bytes before the name
    assert int.from_bytes(data[position - 40:position - 36], "little") == 5
    data[position - 40:position - 36] = (0xFFFFFFFF).to_bytes(4, "little")
    hive = tmp_path / "many_values.hive"
    hive.write_bytes(bytes(data))
    reads = counting_reads(monkeypatch)
    problems: list = []

    findings = process_hive_file(hive, target_to_dict(ACTIVITY_MODERATOR), problems=problems)

    # 5 values handed over, none skipped by regipy: at most 5 + 0 + 1 reads
    list_start = 4096 + 4 + int.from_bytes(data[position - 36:position - 32], "little")
    assert reads[list_start] <= 5 + 0 + 1
    got = [extra_of(f)["executable_path"] for f in findings if f.path.startswith(BAM_1002 + "\\")]
    assert got == NAMES_1002
    assert problems == [HiveProblem(
        subject=f"BAM/DAM key {BAM_1002}",
        detail="5 of its 4294967295 values could be read; the other 4294967290 were not "
               "read, and entries among them may be missing",
    )]
    # The other rows are those of the fixture
    assert sorted(f.path for f in findings) == sorted(f.path for f in findings_of(ACTIVITY_MODERATOR))


def test_many_entries_for_one_record_hold_one_record_at_a_time(tmp_path, monkeypatch):
    """A list of many entries that all point to one record with a long name:
    the records read here are not kept, at most two exist at one time."""
    entries = 300
    data = bytearray(NAMES_HIVE.read_bytes())
    position = key_name_position(data, f"{SID}-1002".encode("latin-1") + b"\x00")
    # A value record with a 1-byte name of 65,000 letters, data in the record
    record_at = len(data)
    name = b"\xe4" * 65_000
    data += (-(8 + 20 + len(name))).to_bytes(4, "little", signed=True)
    data += b"vk" + len(name).to_bytes(2, "little") + (0x80000004).to_bytes(4, "little")
    data += (7).to_bytes(4, "little") + (4).to_bytes(4, "little")  # REG_DWORD 7
    data += (1).to_bytes(2, "little") + bytes(2) + name
    list_at = len(data)
    data += (-(4 + 4 * entries)).to_bytes(4, "little", signed=True)
    data += (record_at - 4096).to_bytes(4, "little") * entries
    # values_count and values_list_offset stand 40 and 36 bytes before the name
    data[position - 40:position - 36] = entries.to_bytes(4, "little")
    data[position - 36:position - 32] = (list_at - 4096).to_bytes(4, "little")
    hive_file = tmp_path / "one_record.hive"
    hive_file.write_bytes(bytes(data))

    live = {"now": 0, "most": 0, "made": 0}

    class CountedRecord(names._ValueRecord):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            live["now"] += 1
            live["made"] += 1
            live["most"] = max(live["most"], live["now"])

        def __del__(self):
            live["now"] -= 1

    monkeypatch.setattr(names, "_ValueRecord", CountedRecord)
    key = _get_key_robust(RegistryHive(str(hive_file)), BAM_1002)

    got = 0
    for value, value_name in iter_named_values(key, trim_values=False):
        assert value_name == "ä" * 65_000
        assert value.value == 7
        got += 1

    assert got == entries
    assert live["made"] == entries
    assert live["most"] <= 2


def test_another_key_read_between_two_values():
    """While the values of one key are handed over, the values of another key
    of the same hive are read; both come out right."""
    hive = RegistryHive(str(NAMES_HIVE))
    key = _get_key_robust(hive, BAM_1002)
    other = _get_key_robust(hive, BAM_1001)
    other_alone = [(v.value, n) for v, n in iter_named_values(other, trim_values=False)]
    alone = [(v.value, n) for v, n in iter_named_values(key, trim_values=False)]

    nested = []
    for value, value_name in iter_named_values(key, trim_values=False):
        assert [(v.value, n) for v, n in iter_named_values(other, trim_values=False)] == other_alone
        assert [key_name(k) for k in _get_key_robust(hive, USERS).iter_subkeys()][0] == f"{SID}-1001-äöüé"
        nested.append((value.value, value_name))

    assert [n for _, n in nested] == NAMES_1002
    assert nested == alone
    assert other_alone[0][1] == f"{VOLUME}\\Users\\Jörg\\Bücher\\Ärger-é.exe"


def damaged_copy(tmp_path: Path, value_name: bytes) -> Path:
    """A copy of the hive with the signature of one value record broken."""
    data = bytearray(NAMES_HIVE.read_bytes())
    assert data.count(value_name) == 1
    position = data.find(value_name)
    # vk record: "vk", name length, data size, data offset, type, flags,
    # padding (20 bytes), then the name
    assert data[position - 20:position - 18] == b"vk"
    data[position - 20:position - 18] = b"xx"
    damaged = tmp_path / "damaged_names.hive"
    damaged.write_bytes(bytes(data))
    return damaged


def test_values_before_a_damaged_record_keep_their_names(tmp_path):
    problems: list = []
    hive = damaged_copy(tmp_path, f"{VOLUME}\\Users\\Öznur\\after.exe".encode("latin-1"))

    findings = process_hive_file(hive, target_to_dict(ACTIVITY_MODERATOR), problems=problems)

    got = [extra_of(f)["executable_path"] for f in findings if f.path.startswith(BAM_1002 + "\\")]
    assert got == [
        f"{VOLUME}\\Users\\Ünal\\ä.exe",
        f"{VOLUME}\\Users\\Пётр\\x.exe",
        f"{VOLUME}\\Users\\X\ufffdQ\\broken.exe",
        f"{VOLUME}\\Users\\stored-\ufffd\\x.exe",
    ]
    assert problems == [HiveProblem(
        subject=f"BAM/DAM key {BAM_1002}",
        detail="4 of its 5 values could be read; the other 1 were not read, "
               "and entries among them may be missing",
    )]


# ---------------------------------------------------------------------------
# Ingestion: the rows in the database hold the letters
# ---------------------------------------------------------------------------

def test_ingestion_stores_the_letters(tmp_path, evidence_db, case_context):
    output_dir = tmp_path / "registry"
    (output_dir / "hives").mkdir(parents=True)
    shutil.copy(NAMES_HIVE, output_dir / "hives" / "p1_SYSTEM.hive")
    manifest = {
        "run_id": "run-213",
        "extracted_hives": [{
            "original_path": "/Windows/System32/config/SYSTEM",
            "partition_index": 1,
            "filename": "SYSTEM",
            "logical_hive": "SYSTEM",
            "copy_status": "ok",
            "local_path": "hives/p1_SYSTEM.hive",
        }],
    }
    callbacks = Mock()

    result = ingestion.run_registry_ingestion(
        manifest_data=manifest,
        evidence_conn=evidence_db,
        evidence_id=case_context.evidence_id,
        callbacks=callbacks,
        output_dir=output_dir,
        config={"run_id": "run-213"},
    )

    assert result == {"inserted": 7, "errors": 0}
    stored = evidence_db.execute(
        "SELECT path, value FROM os_indicators WHERE evidence_id = ? AND path LIKE ?",
        (case_context.evidence_id, f"{BAM_1001}%"),
    ).fetchall()
    name = f"{VOLUME}\\Users\\Jörg\\Bücher\\Ärger-é.exe"
    assert [tuple(r) for r in stored] == [(f"{BAM_1001}\\{name}", f"{name} (last: 2024-07-28 01:49:26)")]
