"""Values that regipy cuts unless it is called with ``trim_values=False`` (#219).

regipy's ``iter_values()`` hands binary data over as hex text cut after 128
bytes and cuts a text after 256 characters. The readers below read the
values with ``trim_values=False``. The tests read
``tests/fixtures/registry_bam_dam/registry_values.hive``, built with hivex by
``make_fixture.py`` and ``fill_values_hive.pl`` (everything in it is made
up); nothing of regipy is mocked.
"""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from regipy.registry import NKRecord, RegistryHive

from core.dpapi import _lsa
from core.dpapi._errors import LSAError
from extractors.browser.ie_legacy.typed_urls.extractor import IETypedURLsExtractor
from extractors.system.registry.parser import _get_key_robust, process_hive_file
from extractors.system.registry.rules import (
    SYSTEM_INFO_SOFTWARE,
    USER_ACTIVITY,
    target_to_dict,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "registry_bam_dam"
VALUES_HIVE = FIXTURES / "registry_values.hive"
NAMES_HIVE = FIXTURES / "registry_names.hive"
BAM_DAM_HIVE = FIXTURES / "bam_dam_SYSTEM.hive"

# The made-up contents of the hive (fill_values_hive.pl)
EXPLORER = "Software\\Microsoft\\Windows\\CurrentVersion\\Explorer"
WHEEL = f"{EXPLORER}\\WordWheelQuery"
RECENT_JPG = f"{EXPLORER}\\RecentDocs\\.jpg"
TYPED = "Software\\Microsoft\\Internet Explorer\\TypedURLs"
RUN = "Microsoft\\Windows\\CurrentVersion\\Run"
LONG_TERM = (
    "Rechnung Lieferant Nummer 2024-0815 Mahnung zweite Stufe Betreibung Antwort"
)
LONG_FILE = "Protokoll der Sitzung vom 18. Juni 2022 mit allen Beilagen und Fotos.jpg"
# UTF-16LE with a lone high surrogate in place of the third character
BROKEN_TERM = "Su".encode("utf-16-le") + b"\x00\xd8" + "che".encode("utf-16-le")
BROKEN_FILE = "Bild".encode("utf-16-le") + b"\x00\xd8" + ".jpg".encode("utf-16-le")
LONG_URL = "http://example.com/search?q=" + "a" * 272
LONG_TEXT = "C:\\Tools\\long.exe " + "-x " * 94
# 2024-07-28 01:49:26.1234567 and 2022-06-18 04:26:40 as FILETIME
FT_A_ISO = "2024-07-28T01:49:26.123457+00:00"
FT_B_ISO = "2022-06-18T04:26:40+00:00"


def counting(n: int) -> bytes:
    return bytes(i % 256 for i in range(n))


def extra_of(finding) -> dict:
    return json.loads(finding.extra_json)


def rows_of(target, hive: Path = VALUES_HIVE, problems: list | None = None) -> dict:
    """The rows of ``target`` by path. Without ``problems`` nothing may be
    reported; with a list, what is reported is put into it."""
    expect_none = problems is None
    problems = [] if problems is None else problems
    findings = process_hive_file(hive, target_to_dict(target), problems=problems)
    if expect_none:
        assert problems == []
    rows: dict = {}
    for finding in findings:
        assert finding.path not in rows, finding.path
        rows[finding.path] = finding
    return rows


def below(rows: dict, path: str) -> dict:
    return {p[len(path) + 1:]: f for p, f in rows.items() if p.startswith(path + "\\")}


def test_fixture_is_a_small_regf_file():
    data = VALUES_HIVE.read_bytes()
    assert data[:4] == b"regf"
    assert len(data) <= 64 * 1024


def test_the_values_are_longer_than_regipy_hands_over_by_default():
    """The cause (regipy 5.2.0): without trim_values=False the data of a
    binary value is hex text of at most 256 digits and a text at most 256
    characters. The values of the hive are longer."""
    hive = RegistryHive(str(VALUES_HIVE))
    wheel = _get_key_robust(hive, WHEEL)
    trimmed = {v.name: v.value for v in wheel.iter_values()}
    whole = {v.name: v.value for v in wheel.iter_values(trim_values=False)}

    assert isinstance(trimmed["1"], str) and len(trimmed["1"]) == 256
    assert whole["1"] == (LONG_TERM + "\0").encode("utf-16-le")
    assert len(whole["1"]) > 128

    typed = _get_key_robust(hive, TYPED)
    assert {v.name: v.value for v in typed.iter_values()}["url2"] == LONG_URL[:256]


class TestRegistryReaderUserActivity:
    @pytest.fixture(scope="class")
    def rows(self):
        return rows_of(USER_ACTIVITY)

    def test_word_wheel_query_gives_the_search_terms_as_text(self, rows):
        terms = below(rows, WHEEL)

        assert {name: f.value for name, f in terms.items()} == {
            "0": "Rechnung 2024",
            "1": LONG_TERM,
            "2": "Su\ufffdche",
            "3": "AB",
            # 4 bytes kept in the value record (#216)
            "4": "a",
        }
        assert extra_of(terms["0"])["search_term"] == "Rechnung 2024"
        assert extra_of(terms["1"])["search_term"] == LONG_TERM
        assert "text_not_valid_utf16" not in extra_of(terms["1"])

    def test_a_search_term_that_is_not_valid_utf16_is_kept_and_marked(self, rows):
        extra = extra_of(below(rows, WHEEL)["2"])

        assert extra["search_term"] == "Su\ufffdche"
        assert extra["text_not_valid_utf16"] is True
        assert extra["search_term_hex"] == (BROKEN_TERM + b"\0\0").hex()

    def test_a_search_term_of_an_odd_length_is_marked(self, rows):
        """Its last byte is left out; the data as stored is kept as hex."""
        extra = extra_of(below(rows, WHEEL)["3"])

        assert extra["search_term"] == "AB"
        assert extra["text_not_valid_utf16"] is True
        assert extra["search_term_hex"] == "41004200000000"

    def test_recent_docs_extension_gives_a_row_per_document(self, rows):
        documents = below(rows, RECENT_JPG)

        assert {name: f.value for name, f in documents.items()} == {
            "0": "Vertrag.jpg",
            "1": LONG_FILE,
            "2": "Bild\ufffd.jpg",
        }
        assert extra_of(documents["1"])["filename"] == LONG_FILE
        assert extra_of(documents["1"])["extension"] == ".jpg"
        assert "text_not_valid_utf16" not in extra_of(documents["1"])

    def test_a_file_name_that_is_not_valid_utf16_is_kept_and_marked(self, rows):
        extra = extra_of(below(rows, RECENT_JPG)["2"])

        assert extra["filename"] == "Bild\ufffd.jpg"
        assert extra["text_not_valid_utf16"] is True
        assert extra["filename_hex"] == BROKEN_FILE.hex()

    def test_typed_urls_have_the_time_of_their_typed_urls_time_value(self, rows):
        urls = below(rows, TYPED)

        assert {name: f.value for name, f in urls.items()} == {
            "url1": "http://example.com/",
            "url2": LONG_URL,
        }
        assert extra_of(urls["url1"])["timestamp_utc"] == FT_A_ISO
        assert extra_of(urls["url2"])["timestamp_utc"] == FT_B_ISO
        assert extra_of(urls["url2"])["url"] == LONG_URL


class TestRegistryReaderAllValues:
    """The Run key of the SOFTWARE rules is read with extract_all_values."""

    @pytest.fixture(scope="class")
    def values(self):
        return below(rows_of(SYSTEM_INFO_SOFTWARE), RUN)

    @pytest.mark.parametrize("name, length", [
        ("binary_long", 300),
        ("binary_short", 10),
        ("none_long", 200),
    ])
    def test_binary_data_is_stored_whole_as_hex(self, values, name, length):
        data = counting(length)
        assert values[name].value == data.hex()
        assert extra_of(values[name])["raw_value"] == data.hex()

    def test_a_resource_list_is_stored_as_hex(self, values):
        """Data that decodes as text is still binary data of its type."""
        data = "Text-like data\0".encode("utf-16-le")
        assert values["resource_list"].value == data.hex()
        assert extra_of(values["resource_list"])["raw_value"] == data.hex()

    @pytest.mark.parametrize("name", ["text_long", "text_short"])
    def test_a_text_is_stored_whole(self, values, name):
        text = {"text_long": LONG_TEXT, "text_short": "C:\\Tools\\short.exe"}[name]
        assert len(LONG_TEXT) > 256
        assert values[name].value == text
        assert extra_of(values[name])["raw_value"] == text


class TestIELegacyTypedUrls:
    @staticmethod
    def parse(hive: Path):
        callbacks = Mock()
        rows = IETypedURLsExtractor()._parse_typed_urls(
            hive, {"logical_path": "/Users/x/NTUSER.DAT"}, "run-1", RegistryHive, callbacks,
        )
        return rows, callbacks

    def test_typed_urls_have_the_time_of_their_typed_urls_time_value(self):
        rows, callbacks = self.parse(VALUES_HIVE)

        assert callbacks.on_error.call_count == 0
        by_url = {row["url"]: row for row in rows}
        assert set(by_url) == {"http://example.com/", LONG_URL}
        assert by_url["http://example.com/"]["first_seen_utc"].startswith("2024-07-28T01:49:26")
        assert by_url[LONG_URL]["first_seen_utc"].startswith("2022-06-18T04:26:40")
        for row in rows:
            assert "Timestamp source: TypedURLsTime" in row["notes"]

    def test_a_hive_without_the_key_gives_no_row_and_no_error(self):
        rows, callbacks = self.parse(BAM_DAM_HIVE)

        assert rows == []
        assert callbacks.on_error.call_count == 0


class TestLsaFallbacks:
    """The values are named "(Default)", which get_value("(default)") does
    not find; the fallbacks read them with iter_values."""

    @pytest.fixture
    def handed_to_decrypt(self, monkeypatch):
        seen: list = []

        def decrypt(key, data):
            seen.append(data)
            raise LSAError("stopped by the test")

        monkeypatch.setattr(_lsa, "_decrypt_lsa_secret", decrypt)
        return seen

    def test_pol_ek_list_is_read_whole(self, handed_to_decrypt):
        with pytest.raises(LSAError, match="stopped by the test"):
            _lsa._extract_lsa_key(VALUES_HIVE.read_bytes(), b"\0" * 16)
        assert handed_to_decrypt == [counting(200)]

    def test_dpapi_system_curr_val_is_read_whole(self, handed_to_decrypt, monkeypatch):
        monkeypatch.setattr(_lsa, "_extract_lsa_key", lambda hive, boot_key: b"\0" * 32)

        with pytest.raises(LSAError, match="stopped by the test"):
            _lsa.extract_dpapi_system_keys(VALUES_HIVE.read_bytes(), b"\0" * 16)
        assert handed_to_decrypt == [counting(180)]


def test_user_assist_rows_are_those_of_trimmed_values(monkeypatch):
    """UserAssist turned regipy's hex text back into bytes; with bytes it
    gives the same rows (the data is 72 bytes, under the cut)."""
    user_assist = "\\UserAssist\\"
    rows = {p: (f.value, f.extra_json) for p, f in rows_of(USER_ACTIVITY, NAMES_HIVE).items()
            if user_assist in p}

    original = NKRecord.iter_values

    def trimmed(self, *args, **kwargs):
        kwargs["trim_values"] = True
        return original(self, *args, **kwargs)

    monkeypatch.setattr(NKRecord, "iter_values", trimmed)
    problems: list = []
    before = {p: (f.value, f.extra_json) for p, f in rows_of(USER_ACTIVITY, NAMES_HIVE, problems).items()
              if user_assist in p}
    # With hex text RecentDocs reads no file name, and says so (#216);
    # UserAssist reports nothing
    assert [p.subject for p in problems] == [
        "Key Software\\Microsoft\\Windows\\CurrentVersion\\Explorer\\RecentDocs\\.jpg"
    ]

    assert len(rows) == 2
    assert rows == before
