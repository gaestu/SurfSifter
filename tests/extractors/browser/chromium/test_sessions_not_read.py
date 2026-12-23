"""Chromium session files (SNSS): what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import struct

import pytest

from extractors.browser.chromium.sessions import ChromiumSessionsExtractor
from extractors.browser.chromium.sessions.snss_parser import (
    PickleReader,
    parse_navigation_entry,
    parse_snss_data,
)
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    not_read_run,
)

DEFAULT = "Users/A/AppData/Local/Google/Chrome/User Data/Default/Sessions/Session_13300000000000000"
WHAT = "Chromium Sessions"
TIME = 13_300_000_000_000_000
ISO = "2022-06-18T04:26:40+00:00"
A, B = "https://a.example/", "https://b.example/"
HEADER = b"SNSS" + struct.pack("<I", 3)


def _command(command_id: int, payload: bytes) -> bytes:
    return struct.pack("<HB", len(payload) + 1, command_id) + payload


def _text(value: str) -> bytes:
    data = value.encode()
    return struct.pack("<i", len(data)) + data + b"\0" * (-len(data) % 4)


def _text16(value: str) -> bytes:
    data = value.encode("utf-16-le")
    return struct.pack("<i", len(data) // 2) + data + b"\0" * (-len(data) % 4)


def _navigation(tab: int, url: str, *, title: bytes = _text16("Title"), referrer: bytes = _text("https://r.example/")) -> bytes:
    body = struct.pack("<ii", tab, 0) + _text(url) + title + _text("state") + struct.pack("<i", 1)
    body += struct.pack("<i", 1) + referrer + struct.pack("<i", 0) + _text(url) + struct.pack("<i", 0)
    body += struct.pack("<q", TIME) + _text16("") + struct.pack("<i", 200)
    return struct.pack("<i", len(body)) + body


def _tab(tab: int, url: str, **fields) -> bytes:
    return _command(0, struct.pack("<ii", 1, tab)) + _command(6, _navigation(tab, url, **fields))


TOO_LONG = struct.pack("<i", 5000)


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumSessionsExtractor())
    run.copy = run.output_dir / "chrome_Default_Session"
    run.manifest({"extracted_path": run.copy.name, "logical_path": DEFAULT, "file_type": "session_timestamped"})
    return run


def _urls(run) -> list:
    return run.values("SELECT url FROM session_tabs")


def test_a_file_without_a_fault(run):
    run.copy.write_bytes(HEADER + _tab(10, A) + _command(255, b"") + _tab(11, B))
    run.ingest().assert_success(DEFAULT)
    assert run.rows(
        "SELECT url, title, referrer_url, timestamp_utc, http_status_code FROM session_tab_history ORDER BY url"
    ) == [(url, "Title", "https://r.example/", ISO, 200) for url in (A, B)]


def test_a_file_without_a_command_is_no_fault(run):
    run.copy.write_bytes(HEADER)
    run.ingest().assert_success(DEFAULT)


def test_an_empty_file_is_named_in_the_inventory(run):
    run.copy.write_bytes(b"")
    run.ingest()
    assert run.log.errors == [] and run.run_log_warnings == []
    assert run.inventory == {DEFAULT: ("ok", "the file is empty (0 bytes)")}
    assert run.statuses == ("success", "success")


GOOD = HEADER + _tab(10, A)


@pytest.mark.parametrize("rest, urls, reason", [
    (_tab(11, B)[:-5], [A],
     "session commands not read in full: read to byte {cut} of {size}: "
     "the next command has {length} byte(s) and is cut off"),
    (b"\x00" * 20, [A],
     "session commands not read in full: read to byte {end} of {size}: the next command has the size 0"),
    (b"\x05", [A],
     "session commands not read in full: read to byte {end} of {size}: the size of the next command is cut off"),
    (_command(7, b"\x01"), [A],
     "session commands: 1 command(s) not read, the first: ValueError: command 7 has only 1 byte(s)"),
    (_command(6, struct.pack("<iii", 20, 11, 0) + TOO_LONG), [A],
     "navigation entries: 1 entry(s) not read, the first: ValueError: a text of 5000 byte(s) does not fit"),
    (_command(6, b"\x01"), [A],
     "navigation entries: 1 entry(s) not read, the first: ValueError: the command has only 1 byte(s)"),
    (_tab(11, B, title=TOO_LONG), [A, B],
     "navigation entries: 1 value(s) of kept entry(s) not read, the first: "
     "ValueError: a text of 10000 byte(s) does not fit"),
], ids=["cut", "size_0", "size_cut", "short", "no_url", "short_entry", "title"])
def test_a_part_that_cannot_be_read(run, rest, urls, reason):
    data = GOOD + rest
    run.copy.write_bytes(data)
    # The command of the window is whole, the one of the page is cut
    places = {"end": len(GOOD), "cut": len(GOOD) + 11, "size": len(data),
              "length": len(_navigation(11, B)) + 1}
    run.ingest().assert_partial(WHAT, DEFAULT, run.copy, reason.format(**places))
    assert _urls(run) == urls


def test_nothing_after_a_text_that_does_not_fit_is_read(run):
    """What follows would be read from the wrong place."""
    run.copy.write_bytes(GOOD + _tab(11, B, referrer=TOO_LONG))
    run.ingest()
    assert run.rows(
        "SELECT title, has_post_data, referrer_url, original_request_url, timestamp_utc, http_status_code"
        f" FROM session_tab_history WHERE url = '{B}'"
    ) == [("Title", 1, None, None, None, None)]


@pytest.mark.parametrize("content, note", [
    (b"SNSS", "File too small for header"),
    (b"x" * 100, "Invalid signature: 0x78787878"),
    (b"SNSS" + struct.pack("<I", 4) + b"x" * 50, "Encrypted SNSS files are not supported"),
    (b"SNSS" + struct.pack("<I", 9) + b"x" * 50, "Unknown SNSS version: 9"),
    (HEADER + b"\x00" * 30, "session commands not read: read to byte 8 of 38"),
])
def test_a_file_of_which_nothing_is_read(run, content, note):
    run.copy.write_bytes(content)
    run.ingest().assert_file_failed(DEFAULT, run.copy, note)
    assert _urls(run) == []


def test_one_file_does_not_cost_the_other(run):
    other = DEFAULT.replace("Default", "Profile 1")
    bad = run.output_dir / "bad"
    bad.write_bytes(b"x" * 100)
    run.copy.write_bytes(GOOD)
    run.manifest(
        {"extracted_path": bad.name, "logical_path": other, "file_type": "session_timestamped", "profile": "Profile 1"},
        {"extracted_path": run.copy.name, "logical_path": DEFAULT, "file_type": "session_timestamped"},
    )
    run.ingest()
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert run.inventory[other][0] == "error" and run.inventory[DEFAULT] == ("ok", None)
    assert _urls(run) == [A]


def test_the_path_of_the_evidence_stays_on_one_line(run):
    """The reasons of a session file hold only numbers; its path is a text."""
    run.copy.write_bytes(GOOD + b"\x05")
    run.manifest({"extracted_path": run.copy.name, "logical_path": f"x\n{FORGED}\x1b[31m/Session_1",
                  "file_type": "session_timestamped"})
    assert_one_line_in_every_log(run, "session commands not read in full")


def test_a_malformed_url_costs_nothing(run):
    run.copy.write_bytes(HEADER + _tab(10, "https://[x/") + _tab(11, A))
    run.ingest().assert_success(DEFAULT)
    assert _urls(run) == ["https://[x/", A]
    assert run.values("SELECT DISTINCT url FROM urls") == ["https://[x/", A]


@pytest.mark.parametrize("kind, reported", [("session", 1), ("tabs", 0)])
def test_the_ids_of_a_tabs_file_stand_for_other_commands(kind, reported):
    """Command 7 is the selected page in a session file, the name of the
    application in a Tabs file."""
    result = parse_snss_data(HEADER + _command(7, b"\x01") + _command(255, b""), kind=kind)
    assert len(result.errors) == reported


@pytest.mark.parametrize("kind, command_id, reported", [
    ("session", 6, 1), ("session", 1, 0), ("tabs", 1, 1), ("tabs", 6, 0), (None, 1, 1), (None, 6, 1),
])
def test_the_command_of_the_pages_depends_on_the_kind(kind, command_id, reported):
    result = parse_snss_data(HEADER + _command(command_id, b"\x01"), kind=kind)
    assert result.is_valid and len(result.errors) == reported


def test_an_active_time_of_zero_is_no_fault():
    assert parse_snss_data(HEADER + _command(21, struct.pack("<iiq", 10, 0, 0)), kind="session").errors == []


class TestPickleReader:
    def test_a_field_that_is_not_there_is_no_damage(self):
        reader = PickleReader(struct.pack("<i", 7))
        assert (reader.read_int32(), reader.read_int32(), reader.read_string(), reader.damaged) == (7, None, None, None)

    @pytest.mark.parametrize("data, read", [
        (TOO_LONG + struct.pack("<i", 7), "read_string"), (TOO_LONG + struct.pack("<i", 7), "read_string16"),
        (struct.pack("<ii", -1, 7), "read_string"), (TOO_LONG, "read_string"), (b"\x01\x02", "read_int32"),
        (b"\x01" * 6, "read_int64"),
    ])
    def test_after_a_value_that_does_not_fit_nothing_is_read(self, data, read):
        reader = PickleReader(data)
        assert getattr(reader, read)() is None
        assert reader.damaged
        assert reader.read_int32() is None

    def test_the_end_before_the_transition_is_named(self):
        errors = []
        body = struct.pack("<iii", 0, 10, 0) + _text(A)
        assert parse_navigation_entry(body, 0, errors)[1].url == A
        assert [str(error) for error in errors] == ["the entry ends before the transition"]
