"""Firefox Sync Data: what of a file cannot be read is reported (#233)."""
from __future__ import annotations

import json

import pytest

from extractors.browser.firefox.sync_data import FirefoxSyncDataExtractor
from tests.fixtures.files_not_read import (  # noqa: F401 - not_read_run is a fixture
    FORGED,
    assert_one_line_in_every_log,
    not_read_run,
)

PATH = "/Users/alice/AppData/Roaming/Mozilla/Firefox/Profiles/a.default/signedInUser.json"
WHAT = "Firefox Sync Data"
DEVICE = {"id": "d1", "name": "Laptop", "type": "desktop", "availableCommands": {"open-uri": "x"}}
ACCOUNT = {"email": "a@b.example", "uid": "u1", "verified": True, "device": DEVICE}


@pytest.fixture
def run(not_read_run):  # noqa: F811
    run = not_read_run(FirefoxSyncDataExtractor())
    run.copy = run.output_dir / "signedInUser.json"
    run.manifest({"extracted_path": run.copy.name, "logical_path": PATH, "browser": "firefox"})
    return run


def _write(run, data) -> None:
    run.copy.write_text(data if isinstance(data, str) else json.dumps(data))


def _counts(run) -> tuple:
    return tuple(run.rows(f"SELECT COUNT(*) FROM {table}")[0][0] for table in ("sync_data", "synced_devices"))


@pytest.mark.parametrize("data, counts", [
    ({"version": 1, "accountData": ACCOUNT}, (1, 1)),
    ({"version": 1, "accountData": {"email": "a@b.example"}}, (1, 0)),
    ({"version": 1, "accountData": {**ACCOUNT, "new": 5}}, (1, 1)),
    # The user is logged out
    ({"version": 1, "accountData": None}, (0, 0)),
    ({"version": 1, "accountData": {}}, (0, 0)),
    ({"version": 1}, (0, 0)),
    ("null", (0, 0)),
], ids=["signed_in", "no_device", "unknown_key", "null", "empty", "missing", "null_file"])
def test_a_file_without_a_fault(run, data, counts):
    _write(run, data)
    run.ingest().assert_success(PATH)
    assert _counts(run) == counts


@pytest.mark.parametrize("given, stored", [("absent", 0), (False, 0), (True, 1)])
def test_the_flag_verified(run, given, stored):
    _write(run, {"accountData": {"uid": "u", **({} if given == "absent" else {"verified": given})}})
    run.ingest().assert_success(PATH)
    assert run.values("SELECT sync_enabled FROM sync_data") == [stored]


@pytest.mark.parametrize("change, reason, counts", [
    ({"email": 5}, "account: 1 value(s) of kept record(s) not read, the first: "
     "TypeError: accountData.email is a number, not a text", (1, 1)),
    ({"verified": "yes"}, "account: 1 value(s) of kept record(s) not read, the first: "
     "TypeError: accountData.verified is a text, not true or false", (1, 1)),
    ({"device": 5}, "device not read: device is a number, not an object", (1, 0)),
    ({"device": {**DEVICE, "name": []}}, "device: 1 value(s) of kept record(s) not read, the first: "
     "TypeError: device.name is a list, not a text", (1, 1)),
    ({"email": None, "uid": None}, "account not read: accountData has no email and no uid", (0, 1)),
], ids=["email", "verified", "device", "device_name", "no_account"])
def test_a_part_that_cannot_be_read(run, change, reason, counts):
    _write(run, {"accountData": {**ACCOUNT, **change}})
    run.ingest().assert_partial(WHAT, PATH, run.copy, reason)
    assert _counts(run) == counts


def test_a_flag_that_cannot_be_used_is_not_called_false(run):
    _write(run, {"accountData": {**ACCOUNT, "verified": "yes"}})
    run.ingest()
    assert run.values("SELECT sync_enabled FROM sync_data") == [None]


@pytest.mark.parametrize("data, note", [
    ({"accountData": {"verified": True}}, "accountData has no email and no uid"),
    ({"accountData": {"email": 5, "uid": []}}, "accountData.email is a number, not a text"),
    ({"accountData": [1]}, "accountData is a list, not an object"),
    ("[]", "the content of the file is a list, not an object"),
    ("{", "Expecting property name"),
    ("", "Expecting value"),
    ("[" * 200_000, ""),
    ('{"accountData": {"uid": ' + "9" * 5000 + "}}", ""),
], ids=["empty_account", "wrong_types", "list", "list_file", "broken", "empty", "deep", "digits"])
def test_a_file_of_which_nothing_is_read(run, data, note):
    _write(run, data)
    run.ingest().assert_file_failed(PATH, run.copy, note)
    assert _counts(run) == (0, 0)


def test_one_file_does_not_cost_the_other(run):
    other = PATH.replace("a.default", "b.default")
    (run.output_dir / "bad").write_text('{"accountData": 5}')
    _write(run, {"accountData": ACCOUNT})
    run.manifest(
        {"extracted_path": "bad", "logical_path": other, "profile": "b.default"},
        {"extracted_path": run.copy.name, "logical_path": PATH},
    )
    run.ingest()
    assert run.statuses == ("partial", "partial") and run.result.counts["failed_files"] == 1
    assert run.inventory[other][0] == "error" and run.inventory[PATH] == ("ok", None)
    assert _counts(run) == (1, 1)


def test_texts_and_keys_sqlite_cannot_store(run):
    _write(run, {"k\ud800": 1, "accountData": {"email": "a\ud800", "uid": "u", "k\udfff": {"x\ud800": 1}}})
    run.ingest().assert_success(PATH)
    assert run.values("SELECT email FROM sync_data") == ["a\\ud800"]


def test_the_same_warnings_are_kept_each_time(run):
    names = [f"k{number:04d}" for number in range(1_500)]
    _write(run, {"accountData": {**ACCOUNT, **dict.fromkeys(reversed(names), 1)}})
    run.ingest()
    kept = run.values("SELECT item_name FROM extraction_warnings WHERE item_name LIKE 'accountData.k%'")
    assert kept == [f"accountData.{name}" for name in names[:1000]]


def test_the_texts_of_the_evidence_stay_on_one_line(run):
    _write(run, {"accountData": {**ACCOUNT, "device": {"id": 5, f"x\n{FORGED}\x1b[31m": 1}}})
    assert_one_line_in_every_log(run, "device")
