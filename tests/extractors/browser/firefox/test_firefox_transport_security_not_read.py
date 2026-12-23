"""Firefox Transport Security: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import pytest

from extractors.browser.firefox.transport_security import FirefoxTransportSecurityExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    not_read_run,
)

PATH = "/Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/a.default/SiteSecurityServiceState.txt"
WHAT = "Firefox HSTS"
A = "a.example:HSTS\t0\t19000\t1893456000000,1,0\n"
B = "b.example:HSTS\t5\t19001\t1893456000000,1,1,2\n"


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxTransportSecurityExtractor())
    run.copy = run.output_dir / "hsts.txt"
    run.manifest({"extracted_path": run.copy.name, "logical_path": PATH, "browser": "firefox"})
    return run


def _hosts(run) -> list:
    return run.values("SELECT decoded_host FROM hsts_entries")


@pytest.mark.parametrize("text, hosts", [
    (A + B, ["a.example", "b.example"]),
    ("", []),
    ("\n# a comment\n\n", []),
    # Types and states this version does not know are no fault
    ("c.example:NEW\t0\t19001\t1893456000000,9,1\n", ["c.example"]),
], ids=["entries", "empty", "blank", "unknown"])
def test_a_file_without_a_fault(run, text, hosts):
    run.copy.write_text(text)
    run.ingest().assert_success(PATH)
    assert _hosts(run) == hosts


@pytest.mark.parametrize("line, reason", [
    ("broken line", "1 line(s) not read, the first: ValueError: line 2 has 1 field(s), not 4"),
    ("b.example\t0\t19001\t1893456000000,1,1", "1 line(s) not read, the first: "
     "ValueError: line 2 does not start with a host and a type"),
    ("^partitionKey=x:HSTS\t0\t19001\t1893456000000,1,1", "1 line(s) not read, the first: "
     "ValueError: line 2 has no host"),
])
def test_a_line_that_is_no_entry(run, line, reason):
    run.copy.write_text(f"{A}{line}\n")
    run.ingest().assert_partial(WHAT, PATH, run.copy, f"HSTS entries: {reason}")
    assert _hosts(run) == ["a.example"]


@pytest.mark.parametrize("fields, count, reason, stored", [
    ("x\t1893456000000,1,1", 1, "last_access of line 2 is no number", (1893456000.0, "force-https", 1)),
    ("19001\tx,1,1", 1, "expiry of line 2 is no number", (None, "force-https", 1)),
    ("19001\t1893456000000,1", 1, "line 2 has no include_subdomains", (1893456000.0, "force-https", None)),
    ("19001\t1893456000000,1,x", 1, "include_subdomains of line 2 is no number", (1893456000.0, "force-https", None)),
    ("19001\t" + "9" * 5000 + ",1,1", 1, "expiry of line 2 is no number", (None, "force-https", 1)),
    ("19001\t" + "9" * 30 + ",1,1", 1, "expiry of line 2 has more than 64 bits", (None, "force-https", 1)),
    ("19001\t,", 3, "expiry of line 2 is no number", (None, None, None)),
], ids=["access", "expiry", "short", "flag", "long", "big", "none"])
def test_a_value_that_cannot_be_read_leaves_the_row(run, fields, count, reason, stored):
    run.copy.write_text(f"{A}b.example:HSTS\t0\t{fields}\n")
    run.ingest().assert_partial(
        WHAT, PATH, run.copy, f"HSTS entries: {count} value(s) of kept line(s) not read, the first: ValueError: {reason}",
    )
    [row] = run.rows("SELECT expiry, mode, include_subdomains FROM hsts_entries WHERE decoded_host = 'b.example'")
    assert (row[0], row[2]) == (stored[0], stored[2])


def test_a_file_of_which_no_line_is_read(run):
    run.copy.write_text("one\ntwo\n")
    run.ingest().assert_file_failed(PATH, run.copy, "HSTS entries: 2 line(s) not read")
    assert _hosts(run) == []


def test_both_forms_of_an_entry_are_usual(run):
    """Up to v0.5.1-beta the one with four values gave a warning."""
    run.copy.write_text(A + B)
    run.ingest()
    assert run.rows("SELECT * FROM extraction_warnings") == []


@pytest.mark.parametrize("expiry_ms, stored, noted", [
    (4102444900000, 4102444900.0, False), (253402300799000, 253402300799.0, False), (253402300800000, None, True),
], ids=["2100", "9999", "later"])
def test_a_time_far_ahead_is_no_fault(run, expiry_ms, stored, noted):
    run.copy.write_text(f"a.example:HSTS\t0\t19000\t{expiry_ms},1,1,0\n")
    run.ingest().assert_success(PATH)
    [(expiry, notes)] = run.rows("SELECT expiry, notes FROM hsts_entries")
    assert expiry == stored and (f"expiry_ms={expiry_ms}" in notes) == noted


def test_the_same_warnings_are_kept_each_time(run):
    names = [f"T{number:04d}" for number in range(1_500)]
    run.copy.write_text("".join(f"a.example:{name}\t0\t19000\t1893456000000,1,1\n" for name in reversed(names)))
    run.ingest()
    kept = run.values("SELECT item_value FROM extraction_warnings WHERE warning_type = 'unknown_entry_type'")
    assert kept == names[:1000]


def test_one_file_does_not_cost_the_other(run):
    other = PATH.replace("a.default", "b.default")
    (run.output_dir / "bad").write_bytes(b"\xff\x00\xff")
    run.copy.write_text(A)
    run.manifest(
        {"extracted_path": "bad", "logical_path": other, "profile": "b.default"},
        {"extracted_path": run.copy.name, "logical_path": PATH},
    )
    run.ingest()
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert run.inventory[other][0] == "error" and run.inventory[PATH] == ("ok", None)
    assert _hosts(run) == ["a.example"]


def test_a_small_file_does_not_give_millions_of_records(run):
    lines = 100_000
    run.copy.write_text("a:H\t0\t0\t,\n" * lines)
    run.ingest()
    status, note = run.inventory[PATH]
    assert status == "partial" and "line(s) not read, the first: ValueError: " in note
    [(warnings,)] = run.rows("SELECT COUNT(*) FROM extraction_warnings")
    assert warnings == 1001


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    run.copy.write_text(f"{A}{FORGED}\x1b[31m\u2028{FORGED}\n")
    assert_one_line_in_every_log(run, "HSTS entries")
