"""The process_log rows of Hash check and List matching (issue #168).

Each run is one row with a run id of its own, which the matches it writes
carry. The row says how the run ended, in the form of migration 0017:
``success``; ``partial`` (matches were kept: a list failed, or the run was
cancelled or stopped on an error after a list was committed); ``error`` or
``cancelled`` (no match was written). ``records_ingested`` is the number of
matches written.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

import core.matching
from app.services import matching_workers
from app.services.matching_workers import (
    FILE_LIST_MATCHING_TASK,
    FileListMatchWorker,
    HashCheckWorker,
)
from extractors._shared.run_id import is_run_id
from tests.fixtures.helpers import prepare_case_with_data

_ROW_SQL = (
    "SELECT run_id, exit_code, status, records_ingested, stdout, stderr, finished_at_utc "
    "FROM process_log WHERE task = ?"
)


@pytest.fixture
def case(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    case_data, evidence_id = prepare_case_with_data(tmp_path)
    hashlists = tmp_path / "home" / ".config" / "surfsifter" / "reference_lists" / "hashlists"
    hashlists.mkdir(parents=True)
    # The image of the case has the MD5 deadbeef
    for name in ("first", "second"):
        (hashlists / f"{name}.txt").write_text("deadbeef\n", encoding="utf-8")
    path = case_data.db_manager.evidence_db_path(evidence_id, "EVID")
    return case_data.db_manager, evidence_id, path


def _rows(path: Path, task: str) -> list[dict]:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    try:
        return [dict(row) for row in conn.execute(_ROW_SQL, (task,))]
    finally:
        conn.close()


def _match_run_ids(path: Path, table: str) -> list:
    conn = sqlite3.connect(path)
    try:
        return [row[0] for row in conn.execute(f"SELECT run_id FROM {table} ORDER BY id")]
    finally:
        conn.close()


def _interrupt_at(worker, call: int, exception) -> None:
    """The ``call``-th check for an interruption stops the run."""
    calls = []

    def check():
        calls.append(True)
        if len(calls) >= call:
            raise exception()

    worker._raise_if_interrupted = check


# --------------------------------------------------------------- hash check
def test_a_hash_check_cancelled_after_a_list_is_partial_and_keeps_its_matches(case):
    manager, evidence_id, path = case
    worker = HashCheckWorker(manager, evidence_id, ["first", "second"])
    # Checks: before the first list, its image, before the second list
    _interrupt_at(worker, 3, matching_workers._HashCheckCancelled)
    worker.run()

    [row] = _rows(path, "hash_check")
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("partial", 0, 1)
    assert row["stdout"] == "matches=1"
    assert json.loads(row["stderr"]) == {
        "error": "cancelled after 1 of 2 lists; the matches of those lists are kept"
    }
    assert is_run_id(row["run_id"])
    assert _match_run_ids(path, "hash_matches") == [row["run_id"]]


def test_a_hash_check_cancelled_before_a_match_is_cancelled(case):
    manager, evidence_id, path = case
    worker = HashCheckWorker(manager, evidence_id, ["first", "second"])
    _interrupt_at(worker, 2, matching_workers._HashCheckCancelled)
    worker.run()

    [row] = _rows(path, "hash_check")
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("cancelled", 1, 0)
    assert row["finished_at_utc"] is not None
    assert _match_run_ids(path, "hash_matches") == []


def test_a_hash_check_whose_list_fails_after_another_is_partial(case):
    manager, evidence_id, path = case
    worker = HashCheckWorker(manager, evidence_id, ["first", "missing"])
    worker.run()

    [row] = _rows(path, "hash_check")
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("partial", 0, 1)
    assert json.loads(row["stderr"])["list"] == "missing"


def test_a_hash_check_whose_only_list_fails_is_an_error(case):
    manager, evidence_id, path = case
    worker = HashCheckWorker(manager, evidence_id, ["missing"])
    worker.run()

    [row] = _rows(path, "hash_check")
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("error", 1, 0)


# --------------------------------------------------------------- list matching
class _Matcher:
    """Stands for ``ReferenceListMatcher``: one match per list, or an error."""

    made: list = []

    def __init__(self, evidence_conn, evidence_id, run_id=None):
        self.conn = evidence_conn
        self.evidence_id = evidence_id
        self.run_id = run_id
        _Matcher.made.append(self)

    def _match(self, name, progress_callback):
        if name == "broken":
            raise ValueError("broken list")
        if progress_callback:
            progress_callback(1, 1)
        self.conn.execute(
            "INSERT INTO file_list_matches(evidence_id, file_list_id, reference_list_name, "
            "match_type, matched_value, matched_at, run_id) VALUES (?, 1, ?, 'hash', 'x', 't', ?)",
            (self.evidence_id, name, self.run_id),
        )
        self.conn.commit()
        return 1

    match_hashlist = _match
    match_filelist = _match


@pytest.fixture
def matcher(monkeypatch):
    _Matcher.made = []
    monkeypatch.setattr(core.matching, "ReferenceListMatcher", _Matcher)
    return _Matcher


def _list_worker(case, lists, qtbot):  # noqa: ARG001
    manager, evidence_id, _ = case
    worker = FileListMatchWorker(manager, evidence_id, lists)
    run = {"finished": [], "error": []}
    worker.finished.connect(run["finished"].append)
    worker.error.connect(run["error"].append)
    return worker, run


def _file_list_entry(case) -> None:
    _, evidence_id, path = case
    conn = sqlite3.connect(path)
    try:
        with conn:
            conn.execute(
                "INSERT INTO file_list(id, evidence_id, file_path, file_name, import_timestamp) "
                "VALUES (1, ?, '/a', 'a', '2026-12-11T08:00:00Z')",
                (evidence_id,),
            )
    finally:
        conn.close()


def test_a_list_matching_run_is_one_row_with_the_run_id_of_its_matches(case, matcher, qtbot):
    _file_list_entry(case)
    worker, run = _list_worker(case, [("hashlist", "one"), ("filelist", "two")], qtbot)
    worker.run()

    [row] = _rows(case[2], FILE_LIST_MATCHING_TASK)
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("success", 0, 2)
    assert json.loads(row["stdout"]) == {"lists": {"one": 1, "two": 1}, "matches": 2}
    assert is_run_id(row["run_id"])
    assert [m.run_id for m in matcher.made] == [row["run_id"]]
    assert _match_run_ids(case[2], "file_list_matches") == [row["run_id"]] * 2
    assert run["finished"] == [{"one": 1, "two": 1}]


def test_a_list_matching_cancelled_after_a_list_is_partial(case, matcher, qtbot):  # noqa: ARG001
    _file_list_entry(case)
    worker, run = _list_worker(case, [("hashlist", "one"), ("hashlist", "two")], qtbot)
    # Checks: before the first list, its progress, before the second list
    _interrupt_at(worker, 3, matching_workers._FileListMatchCancelled)
    worker.run()

    [row] = _rows(case[2], FILE_LIST_MATCHING_TASK)
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("partial", 0, 1)
    assert row["stderr"] == "cancelled after 1 of 2 lists; the matches of those lists are kept"
    assert run["finished"] == [] and run["error"] == []


def test_a_list_matching_cancelled_before_a_match_is_cancelled(case, matcher, qtbot):  # noqa: ARG001
    worker, _ = _list_worker(case, [("hashlist", "one")], qtbot)
    _interrupt_at(worker, 1, matching_workers._FileListMatchCancelled)
    worker.run()

    [row] = _rows(case[2], FILE_LIST_MATCHING_TASK)
    assert (row["status"], row["exit_code"], row["records_ingested"]) == ("cancelled", 1, 0)
    assert row["finished_at_utc"] is not None


@pytest.mark.parametrize("lists, status, written", [
    ([("hashlist", "broken")], "error", 0),
    ([("hashlist", "one"), ("hashlist", "broken")], "partial", 1),
])
def test_a_list_matching_that_fails(case, matcher, qtbot, lists, status, written):  # noqa: ARG001
    _file_list_entry(case)
    worker, run = _list_worker(case, lists, qtbot)
    worker.run()

    [row] = _rows(case[2], FILE_LIST_MATCHING_TASK)
    assert (row["status"], row["records_ingested"]) == (status, written)
    assert row["exit_code"] == (0 if status == "partial" else 1)
    assert row["stderr"] == "ValueError: broken list"
    assert run["error"] == ["broken list"]
