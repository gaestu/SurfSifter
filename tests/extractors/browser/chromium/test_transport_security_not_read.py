"""Chromium TransportSecurity: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import json

import pytest

from extractors.browser.chromium.transport_security import ChromiumTransportSecurityExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    not_read_run,
)

DEFAULT = "Users/A/AppData/Local/Google/Chrome/User Data/Default/TransportSecurity"
WHAT = "Transport Security"
HOSTS = ["aGFzaGVkMQ==", "aGFzaGVkMg=="]


def _entry(host=HOSTS[0], **changes) -> dict:
    entry = {"host": host, "sts_observed": 1700000000.5, "expiry": 1731536000.5,
             "mode": "force-https", "sts_include_subdomains": True, **changes}
    return {key: value for key, value in entry.items() if value != "absent"}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(ChromiumTransportSecurityExtractor())
    run.copy = run.output_dir / "chrome_Default_TransportSecurity"
    run.manifest({"extracted_path": run.copy.name, "logical_path": DEFAULT})
    return run


def _write(run, data) -> None:
    run.copy.write_text(data if isinstance(data, str) else json.dumps(data))


def _hosts(run) -> list:
    return run.values("SELECT hashed_host FROM hsts_entries")


@pytest.mark.parametrize("data, hosts", [
    ({"version": 2, "sts": [_entry(), _entry(HOSTS[1])]}, HOSTS),
    ({"version": 2, "sts": []}, []),
    ({"version": 2, "sts": [_entry()], "unknown": 1}, HOSTS[:1]),
    # A file with sts has no hosts as keys
    ({"version": 2, "sts": [], "unknown": {"expiry": 1}}, []),
    # Version 1: the host is the key; without a host the file is empty
    ({host: _entry("absent") for host in HOSTS}, HOSTS),
    ({}, []),
], ids=["list", "empty_list", "unknown_key", "unknown_object", "mapping", "empty_mapping"])
def test_a_file_without_a_fault(run, data, hosts):
    _write(run, data)
    run.ingest().assert_success(DEFAULT)
    assert _hosts(run) == hosts


@pytest.mark.parametrize("given, stored", [("absent", 0), (False, 0), (True, 1), (1, 1)])
def test_the_flag_for_subdomains(run, given, stored):
    _write(run, {"version": 2, "sts": [_entry(sts_include_subdomains=given)]})
    run.ingest().assert_success(DEFAULT)
    assert run.values("SELECT include_subdomains FROM hsts_entries") == [stored]


@pytest.mark.parametrize("bad, hosts, reason", [
    (5, HOSTS[:1], "1 record(s) not read, the first: the entry is a number, not an object"),
    (_entry("absent"), HOSTS[:1], "1 record(s) not read, the first: ValueError: the entry has no host"),
    (_entry(HOSTS[1], expiry="soon"), HOSTS,
     "1 value(s) of kept record(s) not read, the first: TypeError: expiry is a text, not a number"),
    (_entry(HOSTS[1], sts_include_subdomains="yes"), HOSTS,
     "1 value(s) of kept record(s) not read, the first: "
     "TypeError: sts_include_subdomains is a text, not true or false"),
], ids=["entry", "host", "time", "flag"])
def test_an_entry_that_cannot_be_read(run, bad, hosts, reason):
    _write(run, {"version": 2, "sts": [_entry(), bad]})
    run.ingest().assert_partial(WHAT, DEFAULT, run.copy, f"HSTS entries: {reason}")
    assert _hosts(run) == hosts


def test_a_flag_that_cannot_be_used_is_not_called_false(run):
    _write(run, {"version": 2, "sts": [_entry(sts_include_subdomains="yes")]})
    run.ingest()
    assert run.values("SELECT include_subdomains FROM hsts_entries") == [None]


@pytest.mark.parametrize("data, note", [
    ({"version": 2, "sts": {}}, "sts is an object, not a list"),
    ({"version": 2, "sts": 5, "unknown": {"expiry": 1}}, "sts is a number, not a list"),
    ({"version": 2}, "the file has no list sts and no entry of a host"),
    ({"aGFzaGVkMQ==": 5}, "the entry is a number, not an object"),
    ("[]", "the content of the file is a list, not an object"),
    ("{", "Expecting property name"),
    ("", "Expecting value"),
])
def test_a_file_of_which_nothing_is_read(run, data, note):
    _write(run, data)
    run.ingest().assert_file_failed(DEFAULT, run.copy, note)
    assert _hosts(run) == []


def test_one_file_does_not_cost_the_other(run):
    other = DEFAULT.replace("Default", "Profile 1")
    bad = run.output_dir / "bad"
    bad.write_text('{"sts": 5}')
    _write(run, {"version": 2, "sts": [_entry()]})
    run.manifest(
        {"extracted_path": bad.name, "logical_path": other, "profile": "Profile 1"},
        {"extracted_path": run.copy.name, "logical_path": DEFAULT},
    )
    run.ingest()
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert run.inventory[other][0] == "error" and run.inventory[DEFAULT] == ("ok", None)
    assert _hosts(run) == HOSTS[:1]


def test_a_key_sqlite_cannot_store_does_not_cost_the_warnings(run):
    _write(run, {"version": 2, "sts": [_entry(**{"k\ud800": 1})], "other": 1})
    run.ingest().assert_success(DEFAULT)
    assert run.values("SELECT item_name FROM extraction_warnings") == ["other", "sts[].k\\ud800"]


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    _write(run, {"version": 2, "sts": [_entry(), {"host": 5, f"x\n{FORGED}\x1b[31m": 1}]})
    assert_one_line_in_every_log(run, "HSTS entries")
