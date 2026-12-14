"""Outcome of a File List run from its records (issue #105).

``extractors.system.file_list.run_status`` decides which ``fls`` errors make a
run partial, and turns ``manifest.json`` into the lines of the status row and
of the warning after the automatic generation:

- an error counts unless the partition could not be opened by pytsk3 and has
  no entries; a partition without a record counts;
- the partition line names every partition that is not in the file list;
- the text names the partitions that make the run partial with every error;
- text from the evidence is escaped; a missing or damaged manifest gives no
  text and no exception.
"""
from __future__ import annotations

import json

import pytest

from extractors.system.file_list.run_status import (
    MAX_PARTITIONS_SHOWN,
    coverage_text,
    incomplete_text,
    last_run_text,
    manifest_incomplete_text,
    partitions_with_missing_entries,
    read_manifest,
)


def record(index, description="", *, listed=True, readable=True, fls_failed=False):
    return {
        "index": index,
        "description": description,
        "filesystem_readable": readable,
        "listed": listed,
        "entries": 10 if listed else 0,
        "fls_failed": fls_failed,
    }


def error(partition, pass_type="allocated", exit_code=1, stderr="Cannot read block"):
    return {"partition": partition, "pass_type": pass_type, "exit_code": exit_code, "stderr": stderr}


GPT = [
    record(1, "EFI system partition"),
    record(2, "Microsoft reserved partition", listed=False, readable=False, fls_failed=True),
    record(3, "Basic data partition"),
    record(4, "Basic data partition"),
    record(5, "Windows recovery"),
]


# ---------------------------------------------------------------------------
# Which fls errors make a run partial
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("partition", "expected"),
    [
        (record(2, listed=False, readable=False), []),       # no file system, no entries
        (record(2, listed=False, readable=True), [2]),       # file system, nothing listed
        (record(2, listed=True, readable=True), [2]),        # one pass failed
        (record(2, listed=True, readable=False), [2]),       # fls listed entries anyway
    ],
    ids=["unreadable_empty", "readable_empty", "readable_listed", "unreadable_listed"],
)
def test_which_partition_errors_count(partition, expected):
    assert partitions_with_missing_entries([error(2)], [partition]) == expected


def test_no_errors_no_partitions():
    assert partitions_with_missing_entries([], GPT) == []


def test_partition_without_a_record_counts():
    assert partitions_with_missing_entries([error(7)], GPT) == [7]


def test_each_partition_once_in_ascending_order():
    errors = [error(4, "deleted"), error(3), error(4), error(2)]
    assert partitions_with_missing_entries(errors, GPT) == [3, 4]


# ---------------------------------------------------------------------------
# Lines of the status row and of the warning
# ---------------------------------------------------------------------------

def test_coverage_names_the_partitions_not_listed():
    assert coverage_text({"partitions": GPT}) == (
        "4 of 5 partitions listed; not listed: 2 (Microsoft reserved partition)"
    )


@pytest.mark.parametrize(("encryption_type", "name"), [("bitlocker", "BitLocker"), ("luks", "LUKS")])
def test_coverage_names_the_encryption_signature_of_a_partition_not_listed(encryption_type, name):
    """Issue #43: a partition with a signature is told apart from one without a file system."""
    signed = dict(record(3, "Basic data partition", listed=False, readable=False, fls_failed=True),
                     encryption_type=encryption_type)
    reserved = dict(GPT[1], encryption_type="none")
    parts = [GPT[0], reserved, signed, dict(record(4), encryption_type="bitlocker")]
    assert coverage_text({"partitions": parts}) == (
        "2 of 4 partitions listed; not listed: 2 (Microsoft reserved partition), "
        f"3 (Basic data partition) [{name} signature]"
    )
    # The signature also without a description
    no_description = dict(record(5, listed=False), encryption_type=encryption_type)
    assert coverage_text({"partitions": [no_description]}) == (
        f"0 of 1 partitions listed; not listed: 5 [{name} signature]"
    )
    # Other values ("unreadable": nothing was checked), and a record without the key, name no signature
    others = [
        dict(record(index, "Basic data partition", listed=False), encryption_type=value)
        for index, value in enumerate(["none", "unreadable", None, "veracrypt", ["bitlocker"], 1], start=6)
    ]
    assert coverage_text({"partitions": others + [record(12, listed=False)]}) == (
        "0 of 7 partitions listed; not listed: 6 (Basic data partition), 7 (Basic data partition), "
        "8 (Basic data partition), 9 (Basic data partition), 10 (Basic data partition), "
        "11 (Basic data partition), 12"
    )


def test_coverage_without_description_gives_the_number_only():
    parts = [record(1), record(2, listed=False), record(3, listed=False)]
    assert coverage_text({"partitions": parts}) == "1 of 3 partitions listed; not listed: 2, 3"


def test_coverage_with_every_partition_listed():
    assert coverage_text({"partitions": [record(1), record(2)]}) == "2 of 2 partitions listed"


@pytest.mark.parametrize("partitions", [None, [], "x", [1, "y"]])
def test_coverage_without_partition_records(partitions):
    """A manifest written before #104 has no partition records."""
    assert coverage_text({"partitions": partitions}) is None


def test_incomplete_text_names_every_error_of_the_partition():
    errors = [
        error(3, "allocated", 1, "Cannot read block 42\nsecond line"),
        error(3, "deleted", 2, ""),
        error(4, "deleted"),
    ]
    assert incomplete_text([3], GPT, errors) == (
        "partition 3 (Basic data partition): allocated pass, exit code 1: Cannot read block 42; "
        "deleted pass, exit code 2"
    )


def test_incomplete_text_escapes_text_from_the_evidence():
    parts = [record(3, "<b>Data</b>\nfake line")]
    text = incomplete_text([3], parts, [error(3, stderr="<i>bad</i>")])
    assert "<" not in text and "\n" not in text
    assert "\\x3cb\\x3eData" in text and "\\x3ci\\x3ebad" in text


def test_last_run_text_per_status():
    partial = {
        "status": "partial",
        "partitions": GPT,
        "fls_errors": [error(3, "deleted")],
        "incomplete_partitions": [3],
    }
    assert last_run_text(partial) == (
        "Last generation: partial - fls failed on partition 3 (Basic data partition): "
        "deleted pass, exit code 1: Cannot read block"
    )
    assert last_run_text({"status": "cancelled"}).startswith("Last generation: cancelled")
    assert last_run_text({"status": "error", "error": "No partition\n<b>x</b>"}) == (
        "Last generation: failed - No partition\\n\\x3cb\\x3ex\\x3c/b\\x3e"
    )
    assert last_run_text({"status": "ok"}) is None
    assert last_run_text({}) is None


@pytest.mark.parametrize(
    "manifest",
    [
        None,
        {},
        {"incomplete_partitions": 3},
        {"incomplete_partitions": [[3], "3", True], "partitions": GPT},
        {"incomplete_partitions": [3], "partitions": 5, "fls_errors": "x"},
        {"incomplete_partitions": [3], "partitions": [{"index": [3]}], "fls_errors": [5]},
    ],
)
def test_damaged_manifest_gives_text_without_exception(manifest):
    text = manifest_incomplete_text(manifest)
    assert isinstance(text, str)
    assert "[3]" not in text


# ---------------------------------------------------------------------------
# Reading manifest.json
# ---------------------------------------------------------------------------

def test_read_manifest(tmp_path):
    (tmp_path / "manifest.json").write_text(json.dumps({"status": "partial"}))
    assert read_manifest(tmp_path) == {"status": "partial"}


@pytest.mark.parametrize("content", [None, "", "{broken", "[1, 2]", "\"text\""])
def test_missing_or_unreadable_manifest(tmp_path, content):
    if content is not None:
        (tmp_path / "manifest.json").write_text(content)
    assert read_manifest(tmp_path) is None


# ---------------------------------------------------------------------------
# Many partitions: the status row and the dialog name a limited number
# ---------------------------------------------------------------------------

MANY = 25


def many_partitions_manifest() -> dict:
    return {
        "status": "partial",
        "partitions": [record(index, listed=index == 1) for index in range(1, MANY + 1)],
        "fls_errors": [error(index) for index in range(2, MANY + 1)],
        "incomplete_partitions": list(range(2, MANY + 1)),
    }


def test_coverage_names_at_most_the_limit():
    text = coverage_text(many_partitions_manifest())
    assert text.startswith(f"1 of {MANY} partitions listed; not listed: 2, 3,")
    assert f", {MAX_PARTITIONS_SHOWN + 1}" in text and f", {MAX_PARTITIONS_SHOWN + 2}," not in text
    assert text.endswith(f"(and {MANY - 1 - MAX_PARTITIONS_SHOWN} more; see manifest.json)")


def test_incomplete_text_for_the_ui_is_cut_and_for_the_run_log_is_not():
    manifest = many_partitions_manifest()
    shown = manifest_incomplete_text(manifest)
    assert shown.count("partition ") == MAX_PARTITIONS_SHOWN
    assert shown.endswith(f"(and {MANY - 1 - MAX_PARTITIONS_SHOWN} more; see manifest.json)")

    full = incomplete_text(manifest["incomplete_partitions"], manifest["partitions"], manifest["fls_errors"])
    assert full.count("partition ") == MANY - 1
    assert "more" not in full
